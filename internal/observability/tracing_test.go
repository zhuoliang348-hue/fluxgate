package observability

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/fluxgate/fluxgate/internal/config"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	rpc "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestTracingExporters(t *testing.T) {
	defer goleak.VerifyNone(t)
	c := config.Defaults().Tracing
	disabled, err := NewTracing(t.Context(), c, nil)
	if err != nil || disabled != nil || disabled.HTTP(http.NotFoundHandler()) == nil || disabled.Shutdown(t.Context()) != nil {
		t.Fatal(err)
	}
	c.Enabled = true
	c.Exporter = "invalid"
	if _, err = NewTracing(t.Context(), c, nil); err == nil {
		t.Fatal("invalid exporter")
	}
	c.Exporter = "stdout"
	out, err := NewTracing(t.Context(), c, nil)
	if err != nil {
		t.Fatal(err)
	}
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	if err = out.Shutdown(expired); err != nil {
		t.Fatal(err)
	}
	var posts atomic.Int32
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil || len(data) == 0 || r.URL.Path != "/v1/traces" || r.Method != "POST" {
			t.Error("unexpected OTLP payload", err)
		}
		posts.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(200)
	}))
	defer collector.Close()
	c.Endpoint = collector.URL + "/v1/traces"
	c.Exporter = "otlp_http"
	tr, err := NewTracing(t.Context(), c, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, span := tr.Start(t.Context(), "export", trace.SpanKindInternal)
	span.End()
	if err := tr.Shutdown(t.Context()); err != nil || posts.Load() != 1 {
		t.Fatal(err, posts.Load())
	}
}

func TestTraceContext(t *testing.T) {
	defer goleak.VerifyNone(t)
	c := config.Defaults().Tracing
	c.Enabled = true
	record := tracetest.NewSpanRecorder()
	tr, err := NewTracing(t.Context(), c, record)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Shutdown(t.Context())
	h := tr.HTTP(AccessLog(slog.New(slog.DiscardHandler), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := Upstream(r.Context(), "mock")
		defer span.End()
		if !trace.SpanContextFromContext(ctx).IsValid() {
			t.Error("invalid span")
		}
		w.WriteHeader(503)
	})))
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("traceparent", "invalid")
	h.ServeHTTP(w, req)
	if len(w.Header().Get("X-Trace-ID")) != 32 || len(record.Ended()) != 2 || record.Ended()[1].Status().Code != codes.Error {
		t.Fatal(record.Ended())
	}
	ctx, root := tr.Start(t.Context(), "root", trace.SpanKindInternal)
	defer root.End()
	ctx = metadata.AppendToOutgoingContext(ctx, "foo", "bar")
	invoke := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		if len((carrier{md}).Keys()) != 2 || len(md.Get("traceparent")) != 1 || md.Get("foo")[0] != "bar" {
			t.Fatal(md)
		}
		_, err := tr.UnaryServer(metadata.NewIncomingContext(t.Context(), md), req, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, req any) (any, error) {
			if trace.SpanContextFromContext(ctx).TraceID() != root.SpanContext().TraceID() {
				t.Fatal("disconnected")
			}
			return nil, status.Error(rpc.Unavailable, "down")
		})
		return err
	}
	for _, method := range []string{"ReserveQuota", "SettleQuota", "RefundQuota", "ValidateAPIKey"} {
		if err := UnaryClient(ctx, "/svc/"+method, nil, nil, nil, invoke); status.Code(err) != rpc.Unavailable {
			t.Fatal(err)
		}
	}
	passthrough := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		_, err := (*Tracing)(nil).UnaryServer(ctx, req, nil, func(context.Context, any) (any, error) { return nil, nil })
		return err
	}
	if err := UnaryClient(t.Context(), "", nil, nil, nil, passthrough); err != nil {
		t.Fatal(err)
	}
}
