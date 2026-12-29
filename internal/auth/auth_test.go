package auth

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/ledger"
)

type validator func(context.Context, string) (ledger.Key, error)

func (v validator) ValidateAPIKey(ctx context.Context, h string) (ledger.Key, error) {
	return v(ctx, h)
}

func TestAuthentication(t *testing.T) {
	now := time.Unix(0, 0)
	calls := 0
	a := New(validator(func(ctx context.Context, h string) (ledger.Key, error) {
		calls++
		switch h {
		case HashKey("abc"):
			return ledger.Key{TenantID: "t", KeyID: "k", AllowedModels: []string{"safe"}}, nil
		case HashKey("dead"):
			return ledger.Key{Revoked: true}, nil
		case HashKey("down"):
			return ledger.Key{}, context.DeadlineExceeded
		default:
			return ledger.Key{}, ledger.ErrNotFound
		}
	}), 0, func() time.Time { return now })
	if HashKey("abc") != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatal("hash")
	}
	req := httptest.NewRequest("GET", "/", nil)
	for _, h := range []string{"", "Basic abc", "Bearer", "Bearer  abc", "Bearer abc def", "Bearer abc,def", "Bearer bad", "Bearer dead", "Bearer down"} {
		req.Header.Set("Authorization", h)
		want := ErrInvalid
		if strings.HasSuffix(h, "dead") {
			want = ErrRevoked
		}
		if strings.HasSuffix(h, "down") {
			want = context.DeadlineExceeded
		}
		if _, err := a.Authenticate(req); !errors.Is(err, want) {
			t.Fatal(h, err)
		}
	}
	req.Header.Add("Authorization", "Bearer abc")
	if _, err := a.Authenticate(req); err != ErrInvalid {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "bearer abc")
	before := calls
	for range 2 {
		p, err := a.Authenticate(req)
		if err != nil || !p.Allows("safe") || p.Allows("bad") {
			t.Fatal(p, err)
		}
		if got, ok := FromContext(WithPrincipal(req.Context(), p)); !ok || got.KeyID != "k" {
			t.Fatal(got)
		}
		p.AllowedModels[0] = "bad"
	}
	now = now.Add(10 * time.Second)
	if _, err := a.Authenticate(req); err != nil || calls != before+2 {
		t.Fatal(calls, err)
	}
}

func BenchmarkAuthHit(b *testing.B) {
	a := New(validator(func(context.Context, string) (ledger.Key, error) {
		return ledger.Key{TenantID: "tenant", KeyID: "key"}, nil
	}), time.Hour, nil)
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Authorization", "Bearer benchmark")
	b.ReportAllocs()
	for b.Loop() {
		if _, err := a.Authenticate(req); err != nil {
			b.Fatal(err)
		}
	}
}

func TestM7InvalidateDuringLookup(t *testing.T) {
	var a *Authenticator
	count := 0
	a = New(validator(func(context.Context, string) (ledger.Key, error) {
		count++
		if count == 1 {
			a.InvalidateKeyID("k")
		}
		return ledger.Key{KeyID: "k"}, nil
	}), time.Hour, nil)
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Authorization", "Bearer example")
	for i := range 5 {
		if i == 2 {
			a.InvalidateKeyID("other")
		}
		if i == 3 {
			a.InvalidateKeyID("k")
		}
		if i == 4 {
			a.InvalidateAll()
		}
		if _, err := a.Authenticate(req); err != nil {
			t.Fatal(err)
		}
	}
	if count != 4 {
		t.Fatal(count)
	}
}
