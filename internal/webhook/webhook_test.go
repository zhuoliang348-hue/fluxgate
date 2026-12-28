package webhook

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
)

func TestDestinationPolicy(t *testing.T) {
	for _, u := range []string{
		"file:///etc", "http://127.0.0.1", "http://[::1]", "http://[::ffff:127.0.0.1]",
		"http://192.168.1.1", "http://172.16.0.1", "http://100.64.0.1", "http://10.0.0.1",
		"http://169.254.169.254", "http://[fd00::1]", "http://0.0.0.0", "http://[fe80::1]",
		"http://user@1.1.1.1", "http://1.1.1.1:99999", "http://1.1.1.1:0", "http://1.1.1.1/#x",
	} {
		if err := Validate(t.Context(), u, false); err == nil {
			t.Error("accepted", u)
		}
	}
	if Validate(t.Context(), "http://10.0.0.1", true) == nil {
		t.Error("loopback exception allowed private networks")
	}
	if err := Validate(t.Context(), "https://1.1.1.1:443/notify", false); err != nil {
		t.Fatal(err)
	}
}

func TestDelivery(t *testing.T) {
	cfg := config.Defaults()
	cfg.Batch.AllowLoopbackWebhook = true
	cfg.Worker.BackoffBase = time.Millisecond
	store := batch.NewMemStore()
	for _, tc := range []struct {
		status, want int
		out          string
	}{{302, 1, "failed"}, {400, 1, "failed"}, {500, 3, "failed"}, {200, 1, "delivered"}} {
		var calls atomic.Int32
		h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Location", "/redirected")
			w.WriteHeader(tc.status)
		}))
		b, err := store.Create(t.Context(), batch.Batch{Priority: "low", MaxRetries: 2, WebhookURL: h.URL}, []batch.Item{{Model: "m", Request: []byte("{}")}})
		if err != nil {
			t.Fatal(err)
		}
		if err := Deliver(t.Context(), store, b, &cfg); err != nil {
			t.Fatal(err)
		}
		h.Close()
		b, err = store.Get(t.Context(), b.ID)
		if err != nil || b.WebhookStatus != tc.out || int(calls.Load()) != tc.want {
			t.Fatal(b, err, calls.Load())
		}
	}
}
