// Package httpapi provides the shared OpenAI-compatible wire format.
package httpapi

import (
	"encoding/json/v2"
	"net/http"

	"github.com/fluxgate/fluxgate/internal/adapter"
)

func WriteJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		status = 500
		data = []byte(`{"error":{"type":"server_error","code":"encoding_error","message":"Internal encoding error"}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

type ErrorBody struct {
	Error *adapter.ProviderError `json:"error"`
}

func WriteError(w http.ResponseWriter, e *adapter.ProviderError) {
	WriteJSON(w, e.StatusCode, ErrorBody{Error: e})
}

func WriteModels(w http.ResponseWriter, models []string) {
	data := make([]map[string]any, 0, len(models))
	for _, m := range models {
		data = append(data, map[string]any{"id": m, "object": "model", "created": 0, "owned_by": "fluxgate"})
	}
	WriteJSON(w, 200, map[string]any{"object": "list", "data": data})
}

func SetSSEHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
}
