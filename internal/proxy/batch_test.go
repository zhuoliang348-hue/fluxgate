package proxy

import (
	"context"
	"encoding/json/v2"
	"log/slog"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/batch"
)

func TestBatchOptIn(t *testing.T) {
	cfg := testConfig(t)
	log := slog.New(slog.DiscardHandler)
	gw, err := NewServer(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	if w := call(gw, "POST", "/v1/batches", "{}", nil); w.Code != 404 {
		t.Fatal(w.Code)
	}
	if err = gw.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.Batch.Enabled = true
	if _, err := NewServer(cfg, log); err == nil {
		t.Fatal("missing store")
	}
	opts := Options{BatchStore: batch.NewMemStore()}
	if _, err := NewServerWithOptions(cfg, log, opts); err == nil {
		t.Fatal("missing Redis")
	}
	db := miniredis.RunT(t)
	cfg.Redis.Addr = db.Addr()
	gw, err = NewServerWithOptions(cfg, log, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { gw.Shutdown(context.Background()) })
	const path = "/v1/batches"
	body := `{"items":[` + normalRequest + `],"max_retries":2}`
	for _, invalid := range []string{
		"[]",
		strings.Replace(body, "user", "unknown", 1),
		strings.Replace(body, `"hello"`, "42", 1),
		strings.Replace(body, `"hello"`, "null", 1),
		strings.Replace(body, `"hello"`, "[{}]", 1),
		strings.Replace(body, `"hello"`, "[]", 1),
		strings.Replace(body, `"role":"user","content":"hello"`, `"role":"assistant","content":null`, 1),
		strings.Replace(body, `"model":`, `"max_tokens":0,"model":`, 1),
		strings.Replace(body, `"max_retries":2`, `"webhook_url":"http://127.0.0.1/"`, 1),
		strings.Replace(body, `"max_retries":2`, `"max_retries":-1`, 1),
		strings.Replace(body, `"max_retries":2`, `"priority":"test"`, 1),
	} {
		if w := call(gw, "POST", path, invalid, nil); w.Code != 400 {
			t.Fatal(invalid, w.Code, w.Body)
		}
	}
	if w := call(gw, "POST", path, body, map[string]string{"Idempotency-Key": strings.Repeat("x", 257)}); w.Code != 400 {
		t.Fatal(w.Code)
	}
	for _, valid := range []string{body,
		strings.Replace(body, `"hello"`, `[{"type":"text","text":"x"}]`, 1),
		strings.Replace(body, `"role":"user","content":"hello"`, `"role":"assistant","tool_calls":[{"id":"call"}]`, 1),
	} {
		w := call(gw, "POST", path, valid, nil)
		var b batch.Batch
		if w.Code != 202 || json.Unmarshal(w.Body.Bytes(), &b) != nil || b.MaxRetries != 2 || b.Total != 1 {
			t.Fatal(w.Code, w.Body)
		}
		for _, get := range []string{"/" + b.ID, "/" + b.ID + "/results"} {
			if r := call(gw, "GET", path+get, "", nil); r.Code != 200 {
				t.Fatal(r.Code)
			}
		}
		if r := call(gw, "POST", path+"/"+b.ID+"/cancel", "", nil); r.Code != 200 || !strings.Contains(r.Body.String(), "canceled") {
			t.Fatal(r.Code, r.Body)
		}
	}
	if w := call(gw, "GET", path+"/missing", "", nil); w.Code != 404 {
		t.Fatal(w.Code)
	}
	db.SetError("offline")
	if w := call(gw, "POST", path, body, nil); w.Code != 503 {
		t.Fatal(w.Code)
	}
	db.SetError("")
	if err = gw.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if w := call(gw, "POST", path, body, nil); w.Code != 503 {
		t.Fatal(w.Code)
	}
}
