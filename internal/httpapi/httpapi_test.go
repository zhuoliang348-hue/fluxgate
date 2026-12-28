package httpapi

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxgate/fluxgate/internal/adapter"
)

func TestResponseContracts(t *testing.T) {
	w := httptest.NewRecorder()
	WriteModels(w, []string{"a", "b"})
	var list struct {
		Object string
		Data   []struct{ ID, Object string }
	}
	if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil || list.Object != "list" || len(list.Data) != 2 || list.Data[1].ID != "b" || list.Data[1].Object != "model" {
		t.Fatal(w.Body, err)
	}
	w = httptest.NewRecorder()
	WriteError(w, adapter.NewError(403, "permission_error", "denied", "Access denied"))
	if w.Code != 403 || w.Header().Get("Content-Type") != "application/json" || !strings.Contains(w.Body.String(), `"retryable":false`) || strings.Contains(w.Body.String(), "StatusCode") {
		t.Fatal(w)
	}
	w = httptest.NewRecorder()
	WriteJSON(w, 200, func() {})
	if w.Code != 500 || !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), "encoding_error") {
		t.Fatal(w)
	}
	w = httptest.NewRecorder()
	SetSSEHeaders(w)
	if w.Header().Get("Content-Type") != "text/event-stream" || w.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatal(w.Header())
	}
}
