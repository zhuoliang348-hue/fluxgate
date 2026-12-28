package bench

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/mockllm"
)

func percentile(sorted []time.Duration, p int) time.Duration {
	return sorted[(len(sorted)*p+99)/100-1]
}

// A cold, synchronized burst. Time from release of the gate to the final
// complete HTTP response, including the client -> gateway loopback hop.
func TestStampedeAB(t *testing.T) {
	const n = 100
	var calls atomic.Int64
	h := mockllm.New(mockllm.Config{TTFT: 30 * time.Millisecond})
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); h.ServeHTTP(w, r) }))
	defer mock.Close()
	for _, arm := range []string{"Before", "After"} {
		t.Run(arm, func(t *testing.T) {
			calls.Store(0)
			server := httptest.NewServer(gateway(t, mock.URL, arm == "After", openai.Options{}))
			defer server.Close()
			client := server.Client()
			client.Timeout = 10 * time.Second
			latency := make([]time.Duration, n)
			start := make(chan struct{})
			var ready, done sync.WaitGroup
			ready.Add(n)
			for i := range n {
				done.Go(func() {
					ready.Done()
					<-start
					t0 := time.Now()
					resp, err := client.Post(server.URL+chatPath, "application/json", strings.NewReader(jsonBody))
					if err != nil {
						t.Error(err)
						return
					}
					var data bytes.Buffer
					_, err = data.ReadFrom(resp.Body)
					resp.Body.Close()
					latency[i] = time.Since(t0)
					if err != nil || resp.StatusCode != 200 || !bytes.Contains(data.Bytes(), []byte("hello")) {
						t.Error(resp.StatusCode, err)
					}
				})
			}
			ready.Wait()
			t0 := time.Now()
			close(start)
			done.Wait()
			elapsed := time.Since(t0)
			slices.Sort(latency)
			t.Logf("%s n=%d elapsed=%s p50=%s p95=%s p99=%s upstream=%d", arm, n, elapsed, percentile(latency, 50), percentile(latency, 95), percentile(latency, 99), calls.Load())
			want := int64(n)
			if arm == "After" {
				want = 1
			}
			if calls.Load() != want {
				t.Fatalf("upstream calls=%d want=%d", calls.Load(), want)
			}
		})
	}
}
