package proxy

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/httpapi"
	"github.com/fluxgate/fluxgate/internal/observability"
)

const maxBody = 2 << 20

func fail(w http.ResponseWriter, r *http.Request, err error) {
	e := adapter.AsProviderError(err)
	observability.RequestMetrics(r.Context()).Error = e.Code
	httpapi.WriteError(w, e)
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	if !s.admit() {
		fail(w, r, adapter.NewError(503, "server_error", "draining", "Gateway is shutting down"))
		return
	}
	defer s.finish()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var req adapter.ChatRequest
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		fail(w, r, adapter.NewError(413, "invalid_request_error", "request_too_large", "Request exceeds 2 MiB"))
		return
	case err != nil || json.Unmarshal(body, &req) != nil:
		fail(w, r, adapter.NewError(400, "invalid_request_error", "invalid_json", "Invalid chat request JSON"))
		return
	case strings.TrimSpace(req.Model) == "" || len(req.Messages) == 0:
		fail(w, r, adapter.NewError(400, "invalid_request_error", "missing_fields", "model and messages are required"))
		return
	}
	ctx := r.Context()
	m := observability.RequestMetrics(ctx)
	m.Model, m.Stream = req.Model, req.Stream
	route, ok := s.routes[req.Model]
	if !ok {
		fail(w, r, adapter.NewError(404, "invalid_request_error", "model_not_found", "Model not configured"))
		return
	}
	m.Upstream = route.name
	req.Headers = r.Header.Clone()
	req.Headers.Set("X-Request-ID", observability.RequestID(ctx))
	if req.Stream {
		forwardStream(w, r, route.provider, &req)
		return
	}
	response, err := route.provider.ChatCompletion(ctx, &req)
	if err != nil {
		fail(w, r, err)
		return
	}
	if response.Usage != nil {
		m.Usage = *response.Usage
	}
	httpapi.WriteJSON(w, 200, response)
}

func forwardStream(w http.ResponseWriter, r *http.Request, p adapter.Provider, req *adapter.ChatRequest) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stream, err := p.ChatCompletionStream(ctx, req)
	if err != nil {
		fail(w, r, err)
		return
	}
	// Close is also needed for providers whose Recv blocks on a network read.
	closeStream := sync.OnceFunc(func() { _ = stream.Close() })
	stop := context.AfterFunc(ctx, closeStream)
	defer closeStream()
	defer stop()
	m := observability.RequestMetrics(ctx)
	first := true
	for {
		chunk, err := stream.Recv(ctx)
		switch {
		case ctx.Err() != nil:
			m.Error = "canceled"
			return
		case errors.Is(err, io.EOF):
			if first {
				fail(w, r, io.ErrUnexpectedEOF)
				return
			}
			if writeEvent(w, nil) != nil {
				m.Error = "write_failed"
			}
			return
		case err != nil:
			if first {
				fail(w, r, err)
				return
			}
			// Status is already committed. Signal failure in-band, never fake [DONE].
			e := adapter.AsProviderError(err)
			m.Error = e.Code
			_ = writeEvent(w, httpapi.ErrorBody{Error: e})
			return
		}
		if first {
			m.FirstChunk()
			httpapi.SetSSEHeaders(w)
			first = false
		}
		if chunk.Usage != nil {
			m.Usage = *chunk.Usage
		}
		if err := writeEvent(w, chunk); err != nil {
			m.Error = "write_failed"
			return
		}
	}
}

var eventBuffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func writeEvent(w http.ResponseWriter, event any) error {
	buf := eventBuffers.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 64<<10 {
			eventBuffers.Put(buf)
		}
	}()
	buf.WriteString("data: ")
	if event == nil {
		buf.WriteString("[DONE]")
	} else if err := json.MarshalWrite(buf, event); err != nil {
		return err
	}
	buf.WriteString("\n\n")
	if _, err := w.Write(buf.Bytes()); err != nil {
		return err
	}
	return http.NewResponseController(w).Flush()
}
