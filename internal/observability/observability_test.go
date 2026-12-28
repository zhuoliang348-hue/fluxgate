package observability

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxgate/fluxgate/internal/config"
)

func TestAccessLogAndIDs(t *testing.T) {
	var logs bytes.Buffer
	log := NewLogger(&logs, config.LoggingConfig{Level: "info", Format: "json"})
	var ids []string
	h := RequestIDMiddleware(AccessLog(log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids = append(ids, RequestID(r.Context()))
		m := RequestMetrics(r.Context())
		m.Model = "m"
		m.Upstream = "primary"
		m.Stream = true
		m.FirstChunk()
		m.Usage.TotalTokens = 7
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		_, _ = w.Write([]byte("data"))
	})))
	for i, id := range []string{"trace-1", "", ""} {
		r := httptest.NewRequest("GET", "/stream?secret=hidden", nil)
		r.Header.Set("X-Request-ID", id)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if !w.Flushed || ids[i] == "" || w.Header().Get("X-Request-ID") != ids[i] {
			t.Fatal(ids, w)
		}
		var entry map[string]any
		if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		for _, k := range strings.Fields("request_id method path status stream model upstream ttft_ms total_ms prompt_tokens completion_tokens total_tokens error") {
			if _, ok := entry[k]; !ok {
				t.Errorf("missing field %s", k)
			}
		}
		if entry["request_id"] != ids[i] || entry["path"] != "/stream" || entry["total_tokens"] != float64(7) ||
			entry["status"] != float64(200) || entry["stream"] != true {
			t.Fatal(entry)
		}
		logs.Reset()
	}
	if ids[0] != "trace-1" || ids[1] == ids[2] {
		t.Fatal(ids)
	}
}

func TestPanicRecovery(t *testing.T) {
	var logs bytes.Buffer
	log := NewLogger(&logs, config.LoggingConfig{Level: "error", Format: "text"})
	log.Info("omitted")
	h := AccessLog(log, PanicRecovery(log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/committed" {
			_, _ = w.Write([]byte("partial"))
		}
		panic("private")
	})))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 500 || strings.Contains(w.Body.String(), "private") || !strings.Contains(w.Body.String(), `"error"`) ||
		!strings.Contains(logs.String(), "stack=") || strings.Contains(logs.String(), "omitted") {
		t.Fatal(w, logs.String())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/committed", nil))
	if w.Body.String() != "partial" {
		t.Fatal(w)
	}
}
