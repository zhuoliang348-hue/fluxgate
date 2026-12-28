// Package bench exercises the production gateway through loopback HTTP.
package bench

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/proxy"
)

const chatPath = "/v1/chat/completions"
const jsonBody = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"temperature":0}`
const sseBody = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"stream":true}`

// A fresh default transport per call. Disable keep-alives to release sockets
// immediately rather than leaving thousands of unused idle connections.
type freshTransport struct{}

func (freshTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableKeepAlives = true
	return tr.RoundTrip(r)
}

func gateway(tb testing.TB, url string, cache bool, opts openai.Options) *proxy.Server {
	tb.Helper()
	c, err := config.Load("../configs/gateway.example.yaml")
	if err != nil {
		tb.Fatal(err)
	}
	c.Upstreams = c.Upstreams[:1]
	c.Upstreams[0].BaseURL = url + "/v1"
	c.Cache.Enabled = cache
	gw, err := proxy.NewServerWithOptions(c, slog.New(slog.DiscardHandler), proxy.Options{Upstream: opts})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := gw.Shutdown(context.Background()); err != nil {
			tb.Error(err)
		}
	})
	return gw
}

func BenchmarkProxyAB(b *testing.B) {
	mock := httptest.NewUnstartedServer(mockllm.New(mockllm.Config{ChunkCount: 5}))
	var conns atomic.Int64
	mock.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	mock.Start()
	defer mock.Close()
	for _, arm := range []string{"Before", "After"} {
		for _, format := range []string{"JSON", "SSE"} {
			b.Run(arm+"/"+format, func(b *testing.B) {
				var options openai.Options
				if arm == "Before" {
					options = openai.Options{Transport: freshTransport{}, DisableBufferReuse: true}
				}
				server := httptest.NewServer(gateway(b, mock.URL, false, options))
				defer server.Close()
				conns.Store(0)
				expected := 1
				body := jsonBody
				if format == "SSE" {
					body = sseBody
					expected = 5
				}
				b.ReportAllocs()
				for b.Loop() {
					res, err := server.Client().Post(server.URL+chatPath, "application/json", strings.NewReader(body))
					if err != nil {
						b.Fatal(err)
					}
					data, err := io.ReadAll(res.Body)
					res.Body.Close()
					if err != nil || res.StatusCode != 200 || !bytes.Contains(data, []byte(`"usage"`)) || bytes.Count(data, []byte("hello")) != expected || format == "SSE" && !bytes.HasSuffix(data, []byte("data: [DONE]\n\n")) {
						b.Fatalf("%v: %s", err, data)
					}
				}
				b.ReportMetric(float64(conns.Load()), "connections")
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "req/s")
			})
		}
	}
}
