package observability

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const scope = "github.com/fluxgate/fluxgate"

// Tracing is process-local. A disabled instance starts no exporter or background work.
type Tracing struct{ provider *sdktrace.TracerProvider }

func NewTracing(ctx context.Context, c config.TracingConfig, processor sdktrace.SpanProcessor) (*Tracing, error) {
	if !c.Enabled {
		return nil, nil
	}
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(c.SampleRatio))),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", c.ServiceName))),
	}
	if processor != nil {
		opts = append(opts, sdktrace.WithSpanProcessor(processor))
	}
	var exporter sdktrace.SpanExporter
	var err error
	switch c.Exporter {
	case "none":
	case "stdout":
		exporter, err = stdouttrace.New()
	case "otlp_http":
		var options []otlptracehttp.Option
		if c.Endpoint != "" {
			options = append(options, otlptracehttp.WithEndpointURL(c.Endpoint))
		}
		exporter, err = otlptracehttp.New(ctx, options...)
	default:
		return nil, fmt.Errorf("unknown tracing exporter %q", c.Exporter)
	}
	if err != nil {
		return nil, err
	}
	if exporter != nil {
		opts = append(opts, sdktrace.WithBatcher(exporter))
	}
	return &Tracing{sdktrace.NewTracerProvider(opts...)}, nil
}

func (t *Tracing) Shutdown(ctx context.Context) error {
	if t == nil {
		return nil
	}
	// An already expired HTTP drain context would leave the SDK marked
	// shut down before its batch processor was stopped. Bound export separately.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return t.provider.Shutdown(ctx)
}

func (t *Tracing) Start(ctx context.Context, name string, kind trace.SpanKind) (context.Context, trace.Span) {
	return t.provider.Tracer(scope).Start(ctx, name, trace.WithSpanKind(kind))
}

func (t *Tracing) HTTP(next http.Handler) http.Handler {
	if t == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := t.Start(ctx, "gateway.http", trace.SpanKindServer)
		defer span.End()
		w.Header().Set("X-Trace-ID", span.SpanContext().TraceID().String())
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func traceHTTP(ctx context.Context, route string, statusCode int) string {
	span := trace.SpanFromContext(ctx)
	if !span.SpanContext().IsValid() {
		return ""
	}
	span.SetAttributes(attribute.String("http.route", route), attribute.Int("http.response.status_code", statusCode))
	if statusCode >= 500 {
		span.SetStatus(codes.Error, http.StatusText(statusCode))
	}
	return span.SpanContext().TraceID().String()
}

// Child spans inherit the request's provider even for cancellation-isolated loads.
func Upstream(ctx context.Context, name string) (context.Context, trace.Span) {
	return trace.SpanFromContext(ctx).TracerProvider().Tracer(scope).Start(ctx, "proxy.upstream", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("upstream", name)))
}

func SpanError(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "operation failed")
	}
}

// Use a copy of outgoing metadata to avoid mutating the caller's map.
type carrier struct{ metadata.MD }

func (m carrier) Get(k string) string {
	if v := m.MD.Get(k); len(v) > 0 {
		return v[0]
	}
	return ""
}
func (m carrier) Set(k, v string) { m.MD.Set(k, v) }
func (m carrier) Keys() []string  { return slices.Collect(maps.Keys(m.MD)) }

func UnaryClient(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	parent := trace.SpanFromContext(ctx)
	if !parent.SpanContext().IsValid() {
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	ctx, span := parent.TracerProvider().Tracer(scope).Start(ctx, "grpc.client."+path.Base(method), trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	}
	md.Delete("tracestate")
	propagation.TraceContext{}.Inject(ctx, carrier{md})
	err := invoke(metadata.NewOutgoingContext(ctx, md), method, req, reply, cc, opts...)
	if err != nil {
		span.SetStatus(codes.Error, status.Code(err).String())
	}
	return err
}

func (t *Tracing) UnaryServer(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if t == nil {
		return handler(ctx, req)
	}
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = propagation.TraceContext{}.Extract(ctx, carrier{md})
	method := path.Base(info.FullMethod)
	ctx, span := t.Start(ctx, "grpc.server."+method, trace.SpanKindServer)
	defer span.End()
	var op string
	switch method {
	case "ReserveQuota":
		op = "ledger.reserve"
	case "SettleQuota":
		op = "ledger.settle"
	case "RefundQuota":
		op = "ledger.refund"
	}
	if op != "" {
		var child trace.Span
		ctx, child = t.Start(ctx, op, trace.SpanKindInternal)
		defer child.End()
	}
	result, err := handler(ctx, req)
	if err != nil {
		span.SetStatus(codes.Error, status.Code(err).String())
		SpanError(trace.SpanFromContext(ctx), err)
	}
	return result, err
}
