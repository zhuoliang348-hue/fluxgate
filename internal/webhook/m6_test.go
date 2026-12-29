package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
)

func TestM6Signature(t *testing.T) {
	c := config.Defaults()
	c.Batch.AllowLoopbackWebhook = true
	c.Batch.WebhookSecret = "m6-test"
	db := batch.NewMemStore()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		ts, sig := r.Header.Get("X-FluxGate-Timestamp"), r.Header.Get("X-FluxGate-Signature")
		mac := hmac.New(sha256.New, []byte(c.Batch.WebhookSecret))
		fmt.Fprintf(mac, "%s.%s", ts, body)
		if sig != fmt.Sprintf("sha256=%x", mac.Sum(nil)) {
			t.Error("incorrect HMAC")
		}
		verify := func(timestamp string, b []byte, now time.Time) bool {
			return VerifySignature(c.Batch.WebhookSecret, timestamp, sig, b, now, time.Minute)
		}
		now := time.Now()
		if !verify(ts, body, now) || verify(ts, append(body, ' '), now) || verify(ts, body, now.Add(2*time.Minute)) || verify(ts, body, now.Add(-2*time.Minute)) || verify("bad", body, now) {
			t.Error("signature or time window")
		}
	}))
	defer h.Close()
	b, err := db.Create(t.Context(), batch.Batch{Priority: "low", MaxRetries: 1, WebhookURL: h.URL}, []batch.Item{{Model: "m", Request: []byte("{}")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := Deliver(t.Context(), db, b, &c); err != nil {
		t.Fatal(err)
	}
	b, err = db.Get(t.Context(), b.ID)
	if err != nil || b.WebhookStatus != "delivered" {
		t.Fatal(b, err)
	}
}
