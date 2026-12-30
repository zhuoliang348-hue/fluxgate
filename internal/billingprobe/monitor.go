// Package billingprobe checks provider account balances independently of inference.
package billingprobe

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
)

type Status string

const (
	StatusOK           Status = "ok"
	StatusUnconfigured Status = "unconfigured"
	StatusUnsupported  Status = "unsupported"
	StatusError        Status = "error"
)

type BalanceDetail struct {
	Currency        string  `json:"currency"`
	TotalBalance    float64 `json:"total_balance"`
	GrantedBalance  float64 `json:"granted_balance,omitempty"`
	ToppedUpBalance float64 `json:"topped_up_balance,omitempty"`
	CashBalance     float64 `json:"cash_balance,omitempty"`
	CreditAmount    float64 `json:"credit_amount,omitempty"`
}

type Snapshot struct {
	Upstream            string          `json:"upstream"`
	Provider            string          `json:"provider"`
	Status              Status          `json:"status"`
	Available           bool            `json:"available"`
	Currency            string          `json:"currency,omitempty"`
	Balance             float64         `json:"balance"`
	Details             []BalanceDetail `json:"details,omitempty"`
	LowBalanceThreshold float64         `json:"low_balance_threshold"`
	LowBalance          bool            `json:"low_balance"`
	TopUpURL            string          `json:"topup_url,omitempty"`
	CheckedAtUnixMS     int64           `json:"checked_at_unix_ms,omitempty"`
	Error               string          `json:"error,omitempty"`
}

func (s *Snapshot) metadata(threshold float64, link string) {
	s.LowBalanceThreshold, s.TopUpURL = threshold, link
	s.LowBalance = s.Status == StatusOK && (!s.Available || s.Balance <= 0 || threshold > 0 && s.Balance < threshold)
}

type Options struct {
	Timeout, CacheTTL, PollInterval time.Duration
	Now                             func() time.Time
	Nonce                           func() string
}

// A target contains only the parameters that can invalidate a cached result.
type target struct {
	provider, endpoint, id, secret string
}

func probeTarget(u config.UpstreamConfig) target {
	t := target{provider: u.BalanceProvider()}
	switch t.provider {
	case "deepseek":
		t.endpoint, t.secret = deepSeekEndpoint(u), u.APIKey
	case "aliyun_bss":
		t.endpoint, t.id, t.secret = u.BillingEndpoint, u.BillingAccessKeyID, u.BillingAccessKeySecret
		if t.endpoint == "" {
			t.endpoint = "https://business.aliyuncs.com"
		}
	}
	return t
}

func (t target) initial(name string) Snapshot {
	s := Snapshot{Upstream: name, Provider: t.provider, Status: StatusUnconfigured}
	switch {
	case t.provider == "none":
		s.Status = StatusUnsupported
	case t.provider == "aliyun_bss" && (t.id == "" || t.secret == ""):
		s.Error = "missing_aliyun_bss_credentials"
	case t.secret != "":
		s.Error = "not_checked"
	}
	return s
}

type entry struct {
	target   target
	snapshot Snapshot
	checked  time.Time
	done     chan struct{}
}

type Monitor struct {
	opts    Options
	client  *http.Client
	mu      sync.RWMutex
	entries map[string]*entry
	start   sync.Once
	wg      sync.WaitGroup
}

func NewMonitor(opts Options) *Monitor {
	if opts.Timeout <= 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Nonce == nil {
		opts.Nonce = func() string {
			var b [16]byte
			rand.Read(b[:])
			return hex.EncodeToString(b[:])
		}
	}
	// Polls are minutes apart. Avoid leaving idle connections or sharing a
	// transport with inference traffic. Never follow a credentialed redirect.
	client := &http.Client{
		Timeout:       opts.Timeout,
		Transport:     &http.Transport{Proxy: http.ProxyFromEnvironment, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Monitor{opts: opts, client: client}
}

func (m *Monitor) UpdateUpstreams(cfgs []config.UpstreamConfig) {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := make(map[string]*entry, len(cfgs))
	for _, u := range cfgs {
		t := probeTarget(u)
		e := m.entries[u.Name]
		if e == nil || e.target != t {
			e = &entry{target: t, snapshot: t.initial(u.Name)}
		}
		e.snapshot.metadata(u.LowBalanceThreshold, u.RechargeURL())
		next[u.Name] = e
	}
	m.entries = next
}

func (m *Monitor) Snapshots() []Snapshot {
	m.mu.RLock()
	out := make([]Snapshot, 0, len(m.entries))
	for _, e := range m.entries {
		s := e.snapshot
		s.Details = slices.Clone(s.Details)
		out = append(out, s)
	}
	m.mu.RUnlock()
	slices.SortFunc(out, func(a, b Snapshot) int { return strings.Compare(a.Upstream, b.Upstream) })
	return out
}

// Schedule under one lock. Each entry has at most one flight, and distinct
// providers run concurrently. No network operation holds the topology lock.
func (m *Monitor) schedule(ctx context.Context, force bool) []chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	var pending []chan struct{}
	if ctx.Err() != nil {
		return nil
	}
	now := m.opts.Now()
	for name, e := range m.entries {
		t := e.target
		if t.secret == "" || t.provider == "aliyun_bss" && t.id == "" {
			continue
		}
		if e.done == nil {
			if !force && !e.checked.IsZero() && now.Sub(e.checked) < m.opts.CacheTTL {
				continue
			}
			e.done = make(chan struct{})
			m.wg.Go(func() { m.check(ctx, name, e) })
		}
		pending = append(pending, e.done)
	}
	return pending
}

func (m *Monitor) check(ctx context.Context, name string, e *entry) {
	var s Snapshot
	var code string
	if e.target.provider == "deepseek" {
		s, code = m.deepSeek(ctx, e.target)
	} else {
		s, code = m.aliyun(ctx, e.target)
	}
	if code != "" {
		s = Snapshot{Status: StatusError, Error: code}
	} else {
		s.Status = StatusOK
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Late completions cannot republish deleted or rotated credentials.
	if m.entries[name] == e {
		e.checked = m.opts.Now()
		s.Upstream, s.Provider, s.CheckedAtUnixMS = name, e.target.provider, e.checked.UnixMilli()
		s.metadata(e.snapshot.LowBalanceThreshold, e.snapshot.TopUpURL)
		e.snapshot = s
	}
	close(e.done)
	e.done = nil
}

func (m *Monitor) Refresh(ctx context.Context, force bool) []Snapshot {
	for _, done := range m.schedule(ctx, force) {
		select {
		case <-done:
		case <-ctx.Done():
			return m.Snapshots()
		}
	}
	return m.Snapshots()
}

// RefreshAsync is used after a topology change, including in manual polling mode.
func (m *Monitor) RefreshAsync(ctx context.Context) { m.schedule(ctx, false) }

func (m *Monitor) Start(ctx context.Context) {
	if m.opts.PollInterval <= 0 {
		return
	}
	m.start.Do(func() {
		m.wg.Go(func() {
			ticker := time.NewTicker(m.opts.PollInterval)
			defer ticker.Stop()
			for {
				m.Refresh(ctx, false)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	})
}

// Wait joins the poller and outstanding checks after the owner cancels its context.
func (m *Monitor) Wait() { m.wg.Wait() }
