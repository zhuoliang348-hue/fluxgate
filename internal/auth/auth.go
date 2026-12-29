// Package auth authenticates bearer keys without retaining their plaintext.
package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/ledger"
)

var (
	ErrInvalid = errors.New("invalid API key")
	ErrRevoked = errors.New("revoked API key")
)

type Principal struct {
	TenantID, KeyID    string
	RPMLimit, TPMLimit int64
	AllowedModels      []string
}

func (p Principal) Allows(model string) bool {
	return len(p.AllowedModels) == 0 || slices.Contains(p.AllowedModels, model)
}

type principalKey struct{}

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

func FromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

func HashKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

type Validator interface {
	ValidateAPIKey(context.Context, string) (ledger.Key, error)
}

type entry struct {
	principal Principal
	expires   time.Time
}

type Authenticator struct {
	validator  Validator
	ttl        time.Duration
	now        func() time.Time
	mu         sync.Mutex
	cache      map[string]entry
	generation uint64
}

func New(v Validator, ttl time.Duration, now func() time.Time) *Authenticator {
	if now == nil {
		now = time.Now
	}
	if ttl == 0 {
		ttl = 10 * time.Second
	}
	return &Authenticator{validator: v, ttl: ttl, now: now, cache: make(map[string]entry)}
}

func (a *Authenticator) Authenticate(r *http.Request) (Principal, error) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return Principal{}, ErrInvalid
	}
	scheme, raw, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || raw == "" || strings.ContainsAny(raw, " \t\r\n,") {
		return Principal{}, ErrInvalid
	}
	hash := HashKey(raw)
	a.mu.Lock()
	generation := a.generation
	e, ok := a.cache[hash]
	a.mu.Unlock()
	now := a.now()
	if ok && now.Before(e.expires) {
		e.principal.AllowedModels = slices.Clone(e.principal.AllowedModels)
		return e.principal, nil
	}
	k, err := a.validator.ValidateAPIKey(r.Context(), hash)
	if errors.Is(err, ledger.ErrNotFound) {
		return Principal{}, ErrInvalid
	}
	if err != nil {
		return Principal{}, err
	}
	if k.Revoked {
		return Principal{}, ErrRevoked
	}
	p := Principal{k.TenantID, k.KeyID, k.RPMLimit, k.TPMLimit, k.AllowedModels}
	a.mu.Lock()
	// Only positive lookups are cached. Bound retained identities without
	// starting a janitor goroutine or storing attacker-controlled misses.
	if len(a.cache) >= 4096 {
		clear(a.cache)
	}
	if generation == a.generation {
		a.cache[hash] = entry{p, now.Add(a.ttl)}
	}
	a.mu.Unlock()
	p.AllowedModels = slices.Clone(p.AllowedModels)
	return p, nil
}

// Increment the generation even on a miss, so an older in-flight validation
// cannot repopulate the cache after a successful revocation.
func (a *Authenticator) InvalidateKeyID(id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.generation++
	for hash, e := range a.cache {
		if e.principal.KeyID == id {
			delete(a.cache, hash)
		}
	}
}
func (a *Authenticator) InvalidateAll() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.generation++
	clear(a.cache)
}
