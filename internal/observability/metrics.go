package observability

import (
	"context"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/billingprobe"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry owns all series for one server. No default collectors or polling loops.
type Registry struct {
	ExpiredReservations, EstimatedSettlements, RateLimitDeferrals prometheus.Counter
	reg                                                           *prometheus.Registry
	requests, tokens, rejections, cache, cost                     *prometheus.CounterVec
	duration, ttft                                                *prometheus.HistogramVec
	models                                                        atomic.Pointer[map[string]bool]
	breakers                                                      breakerCollector
	balances                                                      upstreamBalanceCollector
}

func NewRegistry(models []string, breakers map[string]*circuitbreaker.Breaker, q *queue.Queue) *Registry {
	reg := prometheus.NewRegistry()
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		v := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "fluxgate", Name: name, Help: help}, labels)
		reg.MustRegister(v)
		return v
	}
	histogram := func(name, help string, labels ...string) *prometheus.HistogramVec {
		v := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "fluxgate", Name: name, Help: help, Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120}}, labels)
		reg.MustRegister(v)
		return v
	}
	m := &Registry{reg: reg,
		ExpiredReservations:  counter("billing_expired_reservations_total", "Expired reservations refunded.").WithLabelValues(),
		EstimatedSettlements: counter("billing_estimated_settlements_total", "Stream settlements using estimated usage.").WithLabelValues(),
		RateLimitDeferrals:   counter("worker_ratelimit_deferrals_total", "Batch leases deferred by rate limits.").WithLabelValues(),
		requests:             counter("http_requests_total", "Completed gateway requests.", "method", "path", "status", "model", "upstream", "cache_status"),
		duration:             histogram("http_request_duration_seconds", "End-to-end HTTP handler duration.", "path", "stream"),
		ttft:                 histogram("llm_ttft_seconds", "Time to first decoded streaming chunk.", "model", "upstream"),
		tokens:               counter("llm_tokens_total", "Provider tokens, excluding cache hits and shared waiters.", "model", "upstream", "kind"),
		rejections:           counter("ratelimit_rejections_total", "Requests denied by the limiter.", "reason"),
		cache:                counter("cache_events_total", "Chat cache decisions.", "outcome"),
		cost:                 counter("billing_cost_micros_total", "Confirmed charges in micros.", "model"),
	}
	m.breakers.desc = prometheus.NewDesc("fluxgate_circuit_breaker_state", "Closed 0, half-open 1, open 2.", []string{"upstream"}, nil)
	m.UpdateTopology(models, breakers)
	reg.MustRegister(&m.breakers, &m.balances)
	for _, name := range []string{"hit", "miss", "bypass"} {
		m.cache.WithLabelValues(name)
	}
	for _, name := range []string{"rpm", "tpm", "redis"} {
		m.rejections.WithLabelValues(name)
	}
	if q != nil {
		reg.MustRegister(queueCollector{q,
			prometheus.NewDesc("fluxgate_queue_depth", "Live Redis job counts.", []string{"queue"}, nil),
			prometheus.NewDesc("fluxgate_queue_scrape_success", "Whether queue stats were available.", nil, nil)})
	}
	return m
}

func (m *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

func (m *Registry) model(name string) string {
	if name != "" && !(*m.models.Load())[name] {
		return "unknown"
	}
	return name
}

func (m *Registry) Tokens(model, upstream string, usage adapter.Usage) {
	model = m.model(model)
	m.tokens.WithLabelValues(model, upstream, "prompt").Add(float64(max(0, usage.PromptTokens)))
	m.tokens.WithLabelValues(model, upstream, "completion").Add(float64(max(0, usage.CompletionTokens)))
}

func (m *Registry) Charge(model string, micros int64) {
	if micros > 0 {
		m.cost.WithLabelValues(m.model(model)).Add(float64(micros))
	}
}

func (m *Registry) observe(r *http.Request, x *Metrics, elapsed time.Duration) {
	// Use the matched ServeMux template. Never label by user IDs, raw paths or unknown models.
	_, path, ok := strings.Cut(r.Pattern, " ")
	if !ok {
		path = "unmatched"
	}
	method := r.Method
	switch method {
	case "GET", "POST", "HEAD", "DELETE", "PATCH", "PUT", "OPTIONS":
	default:
		method = "OTHER"
	}
	model := m.model(x.Model)
	m.requests.WithLabelValues(method, path, strconv.Itoa(x.Status), model, x.Upstream, x.CacheStatus).Inc()
	m.duration.WithLabelValues(path, strconv.FormatBool(x.Stream)).Observe(elapsed.Seconds())
	if x.firstChunk {
		m.ttft.WithLabelValues(model, x.Upstream).Observe(x.TTFT.Seconds())
	}
	if x.Attempts > 0 {
		m.Tokens(model, x.Upstream, x.Usage)
	}
	if x.Rejection != "" {
		m.rejections.WithLabelValues(x.Rejection).Inc()
	}
	if x.CacheStatus != "" {
		m.cache.WithLabelValues(strings.ToLower(x.CacheStatus)).Inc()
	}
	m.Charge(model, x.CostMicros)
}

type queueCollector struct {
	q              *queue.Queue
	depth, success *prometheus.Desc
}

func (c queueCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.depth; ch <- c.success }
func (c queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := c.q.Stats(ctx)
	if err != nil {
		ch <- prometheus.MustNewConstMetric(c.success, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.success, prometheus.GaugeValue, 1)
	for name, n := range map[string]int64{"high": s.High, "default": s.Default, "low": s.Low, "delayed": s.Delayed, "inflight": s.Inflight, "dlq": s.DLQ} {
		ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(n), name)
	}
}

type breakerCollector struct {
	desc *prometheus.Desc
	live atomic.Pointer[map[string]*circuitbreaker.Breaker]
}

func (c *breakerCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }
func (c *breakerCollector) Collect(ch chan<- prometheus.Metric) {
	for name, b := range *c.live.Load() {
		var value float64
		switch b.Snapshot().State {
		case circuitbreaker.Open:
			value = 2
		case circuitbreaker.HalfOpen:
			value = 1
		}
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, value, name)
	}
}
func (m *Registry) UpdateTopology(models []string, breakers map[string]*circuitbreaker.Breaker) {
	allowed := make(map[string]bool, len(models))
	for _, name := range models {
		allowed[name] = true
	}
	live := maps.Clone(breakers)
	m.models.Store(&allowed)
	m.breakers.live.Store(&live)
}

// SetBalanceSource swaps the in-memory reader without registering new series.
func (m *Registry) SetBalanceSource(source func() []billingprobe.Snapshot) {
	m.balances.source.Store(&source)
}

type upstreamBalanceCollector struct {
	source atomic.Pointer[func() []billingprobe.Snapshot]
}

func balanceDesc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("fluxgate_upstream_"+name, help, append([]string{"upstream", "provider"}, labels...), nil)
}

var (
	balanceAmount    = balanceDesc("balance", "Provider account balance in native currency.", "currency")
	balanceAvailable = balanceDesc("balance_available", "Whether the provider account is available.")
	balanceLow       = balanceDesc("low_balance", "Whether the provider account is low or unavailable.")
	balanceSuccess   = balanceDesc("balance_scrape_success", "Whether the latest balance probe succeeded.")
	balanceChecked   = balanceDesc("balance_last_check_timestamp_seconds", "Unix timestamp of the latest balance probe.")
)

func (*upstreamBalanceCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{balanceAmount, balanceAvailable, balanceLow, balanceSuccess, balanceChecked} {
		ch <- d
	}
}

func (c *upstreamBalanceCollector) Collect(ch chan<- prometheus.Metric) {
	source := c.source.Load()
	if source == nil || *source == nil {
		return
	}
	for _, s := range (*source)() {
		ok := s.Status == billingprobe.StatusOK
		if !ok && s.Status != billingprobe.StatusError {
			continue
		}
		flag := func(d *prometheus.Desc, b bool) {
			var value float64
			if b {
				value = 1
			}
			ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, value, s.Upstream, s.Provider)
		}
		flag(balanceSuccess, ok)
		flag(balanceAvailable, ok && s.Available)
		ch <- prometheus.MustNewConstMetric(balanceChecked, prometheus.GaugeValue, float64(s.CheckedAtUnixMS)/1000, s.Upstream, s.Provider)
		if ok {
			flag(balanceLow, s.LowBalance)
			if s.Currency != "" {
				ch <- prometheus.MustNewConstMetric(balanceAmount, prometheus.GaugeValue, s.Balance, s.Upstream, s.Provider, s.Currency)
			}
		}
	}
}
