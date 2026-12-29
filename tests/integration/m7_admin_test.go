package integration

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"google.golang.org/protobuf/proto"
)

// m6PG checks PostgreSQL 16, creates a private schema and runs the full
// embedded migration sequence twice before handing back the pool.
func TestM7DockerAdmin(t *testing.T) {
	ctx := t.Context()
	pg := ledger.NewPGStore(m6PG(t))
	versions := func() (int64, int64) {
		v, err := pg.GetConfigVersions(ctx, &pb.GetConfigVersionsRequest{})
		mustM3(t, err)
		return v.UpstreamsVersion, v.AuthVersion
	}
	if u, a := versions(); u != 1 || a != 1 {
		t.Fatal(u, a)
	}
	key, err := pg.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: "one", InitialBalanceMicros: 100, Name: "primary", AllowedModels: []string{"a"}})
	mustM3(t, err)
	hash := sha256.Sum256([]byte(key.PlaintextKey))
	checked, err := pg.ValidateAPIKey(ctx, hex.EncodeToString(hash[:]))
	mustM3(t, err)
	if checked.KeyID != key.KeyInfo.KeyId || checked.BalanceMicros != 100 {
		t.Fatal("credential mismatch")
	}
	for _, id := range []string{"one", "two"} {
		_, err = pg.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: id, InitialBalanceMicros: 1000})
		mustM3(t, err)
	}
	upd := &pb.UpdateAPIKeyRequest{KeyId: checked.KeyID, HasRevoked: true, Revoked: true, HasName: true, Name: "renamed", HasRpmLimit: true, RpmLimit: 33, HasTpmLimit: true, TpmLimit: 70, HasAllowedModels: true}
	changed, err := pg.UpdateAPIKey(ctx, upd)
	mustM3(t, err)
	if !changed.KeyInfo.Revoked || changed.AuthVersion != 5 {
		t.Fatal(changed)
	}
	keys, err := pg.ListAPIKeys(ctx, &pb.ListAPIKeysRequest{TenantId: "one"})
	mustM3(t, err)
	if len(keys.Keys) != 2 || strings.Contains(keys.String(), key.PlaintextKey) || !strings.Contains(keys.String(), "renamed") {
		t.Fatal("key list mismatch")
	}
	upd.Revoked = false
	_, err = pg.UpdateAPIKey(ctx, upd)
	mustM3(t, err)
	in := &pb.TopUpTenantRequest{TenantId: "one", TopupId: "credit", AmountMicros: 123, Note: "test"}
	var wg sync.WaitGroup
	var applied atomic.Int32
	for range 20 {
		wg.Go(func() {
			out, e := pg.TopUpTenant(ctx, in)
			if e != nil || out.BalanceMicros != 223 || out.AlreadyExists == out.Applied {
				t.Error(out, e)
				return
			}
			if out.Applied {
				applied.Add(1)
			}
		})
	}
	wg.Wait()
	if applied.Load() != 1 {
		t.Fatal(applied.Load())
	}
	conflict := proto.CloneOf(in)
	conflict.TenantId = "two"
	if _, err = pg.TopUpTenant(ctx, conflict); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	history, err := pg.ListTopUps(ctx, &pb.ListTopUpsRequest{TenantId: "one"})
	mustM3(t, err)
	if len(history.Topups) != 1 || history.Topups[0].AmountMicros != 123 || history.Topups[0].CreatedAtUnixMs == 0 {
		t.Fatal(history)
	}
	u := &pb.UpstreamRecord{Name: "alpha", ProviderType: "openai", BaseUrl: "https://example.org", Models: []string{"a"}, ApiKeyRef: "${PROVIDER_TOKEN}", Weight: 2, Enabled: true, TimeoutMs: 5000, ExtraHeaders: map[string]string{"X-Region": "east"}, ModelMap: map[string]string{"a": "real"}}
	for _, name := range []string{"alpha", "beta"} {
		u.Name = name
		_, err = pg.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: u})
		mustM3(t, err)
	}
	u.ApiKeyRef = ""
	u.Weight = 4
	_, err = pg.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: u, KeepExistingApiKey: true})
	mustM3(t, err)
	list, err := pg.ListUpstreams(ctx, &pb.ListUpstreamsRequest{})
	mustM3(t, err)
	if list.Version != 4 || len(list.Upstreams) != 2 || list.Upstreams[1].ApiKeyRef != "${PROVIDER_TOKEN}" || list.Upstreams[1].Weight != 4 || list.Upstreams[1].ModelMap["a"] != "real" {
		t.Fatal("lost upstream config")
	}
	_, err = pg.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: "beta"})
	mustM3(t, err)
	if _, err = pg.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: "alpha"}); err != ledger.ErrInvalid {
		t.Fatal(err)
	}
	if u, a := versions(); u != 5 || a != 6 {
		t.Fatal(u, a)
	}
	mem := ledger.NewMemStore()
	for _, id := range []string{"one", "two"} {
		mustM3(t, mem.SeedTenant(id, 0))
	}
	var events []*ledger.UsageEvent
	for i, status := range []int32{200, 302, 500, 399, 400, 199, 204} {
		events = append(events, &ledger.UsageEvent{TenantId: []string{"one", "one", "two"}[i%3], KeyId: "k", RequestId: fmt.Sprint(i), Model: []string{"a", "b"}[i%2], StatusCode: status, CacheStatus: []string{"HIT", "MISS"}[i%2], PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7, CostMicros: 11, TtftMs: int64(i * i), TotalMs: int64(50 + i), CreatedAtUnixMs: int64(i) * 1800000})
	}
	for _, db := range []ledger.AdminStore{mem, pg} {
		_, err = db.IngestUsageBatch(ctx, events)
		mustM3(t, err)
	}
	for _, q := range []*pb.GetUsageStatsRequest{{}, {TenantId: "one"}, {FromUnixMs: 1800000, ToUnixMs: 7200000, Model: "b"}, {Model: "missing"}} {
		want, err := mem.GetUsageStats(ctx, q)
		mustM3(t, err)
		got, err := pg.GetUsageStats(ctx, q)
		mustM3(t, err)
		if !proto.Equal(want, got) {
			t.Fatal(want, got)
		}
	}
	tenants, err := pg.ListTenants(ctx, &pb.ListTenantsRequest{})
	mustM3(t, err)
	if len(tenants.Tenants) != 2 || tenants.Tenants[0].BalanceMicros != 223 || tenants.Tenants[0].ActiveKeyCount != 2 || tenants.Tenants[0].UsageEventCount != 5 {
		t.Fatal(tenants)
	}
}
