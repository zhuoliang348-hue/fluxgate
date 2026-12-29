// Package ledger owns the quota state machine. All monetary amounts are USD micros.
package ledger

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"google.golang.org/protobuf/proto"
)

var (
	ErrInsufficientQuota = errors.New("insufficient quota")
	ErrInvalid           = errors.New("invalid ledger arguments")
	ErrNotFound          = errors.New("record not found")
	ErrConflict          = errors.New("request or key identity conflict")
)

type Key struct {
	TenantID, KeyID                   string
	RPMLimit, TPMLimit, BalanceMicros int64
	AllowedModels                     []string
	Revoked                           bool
}

type Balance struct{ BalanceMicros, ReservedMicros, TotalSettledMicros, UsageEventCount int64 }
type Result struct {
	Reserved, AlreadyExists, Settled, Refunded                 bool
	RemainingBalanceMicros, RefundedMicros, ExtraChargedMicros int64
}

type UsageEvent = pb.UsageEvent

type Sink interface {
	IngestUsageBatch(context.Context, []*UsageEvent) (int64, error)
}

type Store interface {
	Sink
	ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (Result, error)
	GetKeyPolicy(ctx context.Context, keyID string) (Key, error)
	ExpireReservations(ctx context.Context, before time.Time, limit int) (int64, error)
	ValidateAPIKey(ctx context.Context, hash string) (Key, error)
	Reserve(ctx context.Context, id, tenant, key, model string, estimate int64) (Result, error)
	Settle(ctx context.Context, id string, actual, prompt, completion int64) (Result, error)
	Refund(ctx context.Context, id, reason string) (Result, error)
	GetTenantBalance(ctx context.Context, tenant string) (Balance, error)
}

type Provisioner interface {
	Store
	// SeedKey initializes a new tenant once. Reconfiguration never resets its balance.
	SeedKey(ctx context.Context, hash string, key Key) error
}

func validKey(hash string, k Key) bool {
	return len(hash) == 64 && strings.Trim(hash, "0123456789abcdef") == "" && k.KeyID != "" && k.TenantID != "" &&
		k.BalanceMicros >= 0 && k.RPMLimit >= 0 && k.TPMLimit >= 0 && k.RPMLimit <= 1e10 && k.TPMLimit <= 1e10
}

func validEvents(events []*UsageEvent) bool {
	for _, e := range events {
		if e == nil || e.RequestId == "" || e.TenantId == "" || e.CostMicros < 0 || e.PromptTokens < 0 || e.CompletionTokens < 0 || e.TotalTokens < 0 {
			return false
		}
	}
	return true
}

const (
	reserved = "RESERVED"
	settled  = "SETTLED"
	refunded = "REFUNDED"
)

type reservation struct {
	ExpiresAt                  time.Time
	Tenant, Key, Model         string
	Estimate                   int64
	State                      string
	Actual, Prompt, Completion int64
	Reason                     string
	Result
}

func (r reservation) duplicate(tenant, key, model string, estimate int64) (Result, error) {
	if r.Tenant != tenant || r.Key != key || r.Model != model || r.Estimate != estimate {
		return Result{}, ErrConflict
	}
	return Result{AlreadyExists: true, Reserved: r.State == reserved, RemainingBalanceMicros: r.RemainingBalanceMicros}, nil
}

func (r *reservation) reserve(b *Balance) error {
	if r.Estimate > b.BalanceMicros {
		return ErrInsufficientQuota
	}
	b.BalanceMicros -= r.Estimate
	b.ReservedMicros += r.Estimate
	r.State = reserved
	r.Result = Result{Reserved: true, RemainingBalanceMicros: b.BalanceMicros}
	return nil
}

// terminal preserves the original receipt on replay, even after subsequent
// transactions. A conflicting terminal operation is a no-op.
func (r reservation) terminal(state string) Result {
	out := r.Result
	if r.State != state {
		return Result{RemainingBalanceMicros: out.RemainingBalanceMicros}
	}
	out.Settled = state == settled
	out.Refunded = state == refunded
	return out
}

func (r *reservation) finish(b *Balance, state string, actual, prompt, completion int64, reason string) {
	r.State, r.Actual, r.Prompt, r.Completion, r.Reason = state, actual, prompt, completion, reason
	diff := r.Estimate - actual
	back, extra := max(diff, 0), min(max(-diff, 0), b.BalanceMicros)
	b.ReservedMicros -= r.Estimate
	b.BalanceMicros += back - extra
	// Actual retains metered usage. The account total tracks only collectible charges.
	b.TotalSettledMicros += r.Estimate - back + extra
	r.Result = Result{RefundedMicros: back, ExtraChargedMicros: extra, RemainingBalanceMicros: b.BalanceMicros}
}

type MemStore struct {
	adminState
	now     func() time.Time
	mu      sync.Mutex
	tenants map[string]*Balance
	keys    map[string]Key
	ids     map[string]string
	records map[string]*reservation
	events  map[string]*UsageEvent
}

func NewMemStore() *MemStore {
	return NewMemStoreWithClock(time.Now)
}

func NewMemStoreWithClock(now func() time.Time) *MemStore {
	return &MemStore{adminState: newAdminState(), now: now, tenants: make(map[string]*Balance), keys: make(map[string]Key), ids: make(map[string]string), records: make(map[string]*reservation), events: make(map[string]*UsageEvent)}
}

func (s *MemStore) SeedKey(ctx context.Context, hash string, k Key) error {
	if !validKey(hash, k) {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if old, ok := s.keys[hash]; ok && (old.TenantID != k.TenantID || old.KeyID != k.KeyID) {
		return ErrConflict
	}
	if old, ok := s.ids[k.KeyID]; ok && old != hash {
		return ErrConflict
	}
	if s.tenants[k.TenantID] == nil {
		s.tenants[k.TenantID] = &Balance{BalanceMicros: k.BalanceMicros}
	}
	if _, ok := s.ids[k.KeyID]; !ok {
		s.metadata[k.KeyID] = keyMetadata{created: s.now().UnixMilli()}
	}
	k.AllowedModels = slices.Clone(k.AllowedModels)
	s.keys[hash], s.ids[k.KeyID] = k, hash
	return nil
}

func (s *MemStore) ValidateAPIKey(ctx context.Context, hash string) (Key, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, ok := s.keys[hash]
	if !ok {
		return Key{}, ErrNotFound
	}
	k.AllowedModels = slices.Clone(k.AllowedModels)
	k.BalanceMicros = s.tenants[k.TenantID].BalanceMicros
	return k, ctx.Err()
}

func (s *MemStore) GetKeyPolicy(ctx context.Context, keyID string) (Key, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, ok := s.keys[s.ids[keyID]]
	if !ok {
		return Key{}, ErrNotFound
	}
	k.AllowedModels = slices.Clone(k.AllowedModels)
	k.BalanceMicros = 0
	return k, ctx.Err()
}

func (s *MemStore) ExpireReservations(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		return 0, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var ids []string
	for id, r := range s.records {
		if r.State == reserved && !r.ExpiresAt.After(before) {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b string) int {
		return cmp.Or(s.records[a].ExpiresAt.Compare(s.records[b].ExpiresAt), strings.Compare(a, b))
	})
	ids = ids[:min(limit, len(ids))]
	for _, id := range ids {
		r := s.records[id]
		r.finish(s.tenants[r.Tenant], refunded, 0, 0, 0, "reservation_expired")
	}
	return int64(len(ids)), nil
}

func (s *MemStore) GetTenantBalance(ctx context.Context, tenant string) (Balance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.tenants[tenant]
	if b == nil {
		return Balance{}, ErrNotFound
	}
	return *b, ctx.Err()
}

func (s *MemStore) Reserve(ctx context.Context, id, tenant, key, model string, estimate int64) (Result, error) {
	return s.ReserveWithTTL(ctx, id, tenant, key, model, estimate, DefaultReservationTTL)
}

func (s *MemStore) ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (Result, error) {
	if ttl <= 0 {
		ttl = DefaultReservationTTL
	}
	if id == "" || model == "" || estimate < 0 {
		return Result{}, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	b := s.tenants[tenant]
	if b == nil || s.keys[s.ids[key]].TenantID != tenant {
		return Result{}, ErrNotFound
	}
	if r := s.records[id]; r != nil {
		return r.duplicate(tenant, key, model, estimate)
	}
	r := &reservation{ExpiresAt: s.now().Add(ttl), Tenant: tenant, Key: key, Model: model, Estimate: estimate}
	if err := r.reserve(b); err != nil {
		return Result{RemainingBalanceMicros: b.BalanceMicros}, err
	}
	s.records[id] = r
	return r.Result, nil
}

func (s *MemStore) Settle(ctx context.Context, id string, actual, prompt, completion int64) (Result, error) {
	return s.finish(ctx, id, settled, actual, prompt, completion, "")
}

func (s *MemStore) Refund(ctx context.Context, id, reason string) (Result, error) {
	return s.finish(ctx, id, refunded, 0, 0, 0, reason)
}

func (s *MemStore) finish(ctx context.Context, id, state string, actual, prompt, completion int64, reason string) (Result, error) {
	if actual < 0 || prompt < 0 || completion < 0 {
		return Result{}, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	r := s.records[id]
	if r == nil {
		return Result{}, ErrNotFound
	}
	if r.State == reserved {
		r.finish(s.tenants[r.Tenant], state, actual, prompt, completion, reason)
	}
	return r.terminal(state), nil
}

func (s *MemStore) IngestUsageBatch(ctx context.Context, events []*UsageEvent) (int64, error) {
	if !validEvents(events) {
		return 0, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	for _, e := range events {
		if s.tenants[e.TenantId] == nil {
			return 0, ErrNotFound
		}
	}
	var n int64
	for _, e := range events {
		if s.events[e.RequestId] == nil {
			s.events[e.RequestId] = proto.CloneOf(e)
			s.tenants[e.TenantId].UsageEventCount++
			n++
		}
	}
	return n, nil
}

// SeedTenant initializes an account for a local demo without creating a
// second bootstrap credential or resetting an existing tenant.
func (s *MemStore) SeedTenant(id string, balance int64) error {
	if !validID(id) || balance < 0 {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tenants[id] == nil {
		s.tenants[id] = &Balance{BalanceMicros: balance}
	}
	return nil
}
