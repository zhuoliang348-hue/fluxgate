// Package admin serves the embedded console and its private management API.
package admin

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/billingprobe"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
)

//go:embed ui/*
var ui embed.FS

type Topology struct {
	Version   int64
	Upstreams []config.UpstreamConfig
	Health    func(string) (circuitbreaker.State, float64, bool)
}

type Hooks struct {
	Billing    *billingprobe.Monitor
	Seeds      func() []*pb.UpstreamRecord
	Current    func() Topology
	Reload     func(*pb.ListUpstreamsResponse) error
	Invalidate func(string)
}

type api struct {
	store  ledger.AdminStore
	hooks  Hooks
	writes sync.Mutex
}

type endpoint func(*http.Request) (any, error)

func New(token string, store ledger.AdminStore, hooks Hooks) http.Handler {
	a := &api{store: store, hooks: hooks}
	mux := http.NewServeMux()
	for route, fn := range map[string]endpoint{
		"GET /admin/v1/upstreams":                   a.list,
		"GET /admin/v1/upstreams/balances":          a.balances,
		"POST /admin/v1/upstreams/balances/refresh": a.balances,
		"PUT /admin/v1/upstreams/{name}":            a.change,
		"DELETE /admin/v1/upstreams/{name}":         a.change,
		"POST /admin/v1/upstreams/reload":           a.change,
		"GET /admin/v1/keys":                        a.keys,
		"POST /admin/v1/keys":                       a.create,
		"PATCH /admin/v1/keys/{id}":                 a.patch,
		"GET /admin/v1/tenants":                     a.tenants,
		"POST /admin/v1/tenants/{id}/topup":         a.credit,
		"GET /admin/v1/tenants/{id}/topups":         a.history,
		"GET /admin/v1/usage/stats":                 a.stats,
	} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			result, err := fn(r)
			if err != nil {
				failure(w, err)
				return
			}
			status := 200
			if route == "POST /admin/v1/keys" {
				status = 201
			}
			respond(w, status, result)
		})
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { failure(w, ledger.ErrNotFound) })
	expected := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Cache-Control", "no-store")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'")
		switch r.URL.Path {
		case "/admin":
			http.Redirect(w, r, "/admin/", http.StatusPermanentRedirect)
			return
		case "/admin/", "/admin/app.js", "/admin/app.css":
			name := "ui/" + strings.TrimPrefix(r.URL.Path, "/admin/")
			if name == "ui/" {
				name += "index.html"
			}
			data, _ := ui.ReadFile(name)
			mediaType := map[string]string{"ui/index.html": "text/html", "ui/app.css": "text/css", "ui/app.js": "text/javascript"}[name]
			h.Set("Content-Type", mediaType+"; charset=utf-8")
			_, _ = w.Write(data)
			return
		}
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare(expected[:], got[:]) != 1 {
			h.Set("WWW-Authenticate", "Bearer")
			respond(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, v)
}

func failure(w http.ResponseWriter, err error) {
	code := 503
	switch {
	case errors.Is(err, ledger.ErrInvalid):
		code = 400
	case errors.Is(err, ledger.ErrConflict):
		code = 409
	case errors.Is(err, ledger.ErrNotFound):
		code = 404
	}
	// Never reflect input, credentials, backend errors or DSNs.
	respond(w, code, map[string]string{"error": http.StatusText(code)})
}

func decode(r *http.Request, v any) error {
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil || len(data) > limit || json.Unmarshal(data, v, json.RejectUnknownMembers(true)) != nil {
		return ledger.ErrInvalid
	}
	return nil
}

func (a *api) keys(r *http.Request) (any, error) {
	out, err := a.store.ListAPIKeys(r.Context(), &pb.ListAPIKeysRequest{TenantId: r.URL.Query().Get("tenant_id")})
	return map[string]any{"keys": out.GetKeys()}, err
}

func (a *api) create(r *http.Request) (any, error) {
	in := new(pb.CreateAPIKeyRequest)
	if err := decode(r, in); err != nil {
		return nil, err
	}
	out, err := a.store.CreateAPIKey(r.Context(), in)
	if err == nil {
		a.hooks.Invalidate(out.KeyInfo.KeyId)
	}
	return out, err
}

func (a *api) patch(r *http.Request) (any, error) {
	var v struct {
		Revoked *bool     `json:"revoked"`
		RPM     *int64    `json:"rpm_limit"`
		TPM     *int64    `json:"tpm_limit"`
		Models  *[]string `json:"allowed_models"`
		Name    *string   `json:"name"`
	}
	if err := decode(r, &v); err != nil {
		return nil, err
	}
	in := &pb.UpdateAPIKeyRequest{KeyId: r.PathValue("id")}
	if v.Revoked != nil {
		in.HasRevoked, in.Revoked = true, *v.Revoked
	}
	if v.RPM != nil {
		in.HasRpmLimit, in.RpmLimit = true, *v.RPM
	}
	if v.TPM != nil {
		in.HasTpmLimit, in.TpmLimit = true, *v.TPM
	}
	if v.Models != nil {
		in.HasAllowedModels, in.AllowedModels = true, *v.Models
	}
	if v.Name != nil {
		in.HasName, in.Name = true, *v.Name
	}
	out, err := a.store.UpdateAPIKey(r.Context(), in)
	if err == nil {
		a.hooks.Invalidate(in.KeyId)
	}
	return out, err
}

func (a *api) tenants(r *http.Request) (any, error) {
	out, err := a.store.ListTenants(r.Context(), &pb.ListTenantsRequest{})
	return map[string]any{"tenants": out.GetTenants()}, err
}

func (a *api) credit(r *http.Request) (any, error) {
	in := new(pb.TopUpTenantRequest)
	if err := decode(r, in); err != nil {
		return nil, err
	}
	in.TenantId = r.PathValue("id")
	return a.store.TopUpTenant(r.Context(), in)
}

func (a *api) history(r *http.Request) (any, error) {
	n, err := number(r.URL.Query().Get("limit"), 32)
	if err != nil {
		return nil, err
	}
	out, err := a.store.ListTopUps(r.Context(), &pb.ListTopUpsRequest{TenantId: r.PathValue("id"), Limit: int32(n)})
	return map[string]any{"topups": out.GetTopups()}, err
}

func number(s string, bits int) (int64, error) {
	if s == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(s, 10, bits)
	if err != nil || n < 0 {
		return 0, ledger.ErrInvalid
	}
	return n, nil
}

func (a *api) stats(r *http.Request) (any, error) {
	q := r.URL.Query()
	in := &pb.GetUsageStatsRequest{TenantId: q.Get("tenant_id"), Model: q.Get("model"), Upstream: q.Get("upstream")}
	var err error
	if window := q.Get("window"); window != "" && window != "all" {
		d := map[string]time.Duration{"1h": time.Hour, "24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour}[window]
		if d == 0 || q.Has("from_ms") || q.Has("to_ms") {
			return nil, ledger.ErrInvalid
		}
		in.FromUnixMs = time.Now().Add(-d).UnixMilli()
	} else {
		if in.FromUnixMs, err = number(q.Get("from_ms"), 64); err != nil {
			return nil, err
		}
		if in.ToUnixMs, err = number(q.Get("to_ms"), 64); err != nil {
			return nil, err
		}
	}
	out, err := a.store.GetUsageStats(r.Context(), in)
	if err != nil {
		return nil, err
	}
	return map[string]any{"summary": out.Summary, "by_model": out.ByModel, "by_bucket": out.ByBucket, "by_upstream": out.ByUpstream}, nil
}

func (a *api) sync(ctx context.Context) error {
	list, err := a.store.ListUpstreams(ctx, &pb.ListUpstreamsRequest{})
	if err != nil {
		return err
	}
	return a.hooks.Reload(list)
}
