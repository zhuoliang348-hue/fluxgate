package proxy

import (
	"bytes"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxgate/fluxgate/internal/mockllm"
)

// Both hops use real loopback HTTP, including serialization, network I/O,
// per-event flushing and reading the complete response at the client.
func benchmarkForward(b *testing.B, body string) {
	gw := gateway(b, mockllm.New(mockllm.Config{ChunkCount: 5}), slog.New(slog.DiscardHandler))
	srv := httptest.NewServer(gw)
	b.Cleanup(srv.Close)
	client := srv.Client()
	b.ReportAllocs()
	for b.Loop() {
		resp, err := client.Post(srv.URL+chatPath, "application/json", strings.NewReader(body))
		if err != nil {
			b.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !bytes.Contains(data, []byte(`"usage"`)) ||
			(body == streamRequest && !bytes.HasSuffix(data, []byte("data: [DONE]\n\n"))) {
			b.Fatalf("bad response: %v %q", err, data)
		}
	}
}

func BenchmarkChatCompletion(b *testing.B)    { benchmarkForward(b, normalRequest) }
func BenchmarkChatCompletionSSE(b *testing.B) { benchmarkForward(b, streamRequest) }
