package ledger

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

func testNode(name string) *pb.UpstreamRecord {
	return &pb.UpstreamRecord{Name: name, ProviderType: "openai", BaseUrl: "https://example.org", ApiKeyRef: "${UPSTREAM_KEY}", Models: []string{"m"}, Weight: 1, TimeoutMs: 10, Enabled: true, ExtraHeaders: map[string]string{"X-Region": "west"}}
}

func TestM7MemoryAdmin(t *testing.T) {
	ctx := t.Context()
	s := NewMemStore()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, bad := range []*pb.CreateAPIKeyRequest{{}, {TenantId: "a", InitialBalanceMicros: -1}, {TenantId: "a", AllowedModels: []string{""}}, {TenantId: "a", RpmLimit: -1}} {
		if _, e := s.CreateAPIKey(ctx, bad); e != ErrInvalid {
			t.Fatal(bad)
		}
	}
	var key string
	for i, tenant := range []string{"a", "b", "a"} {
		out, err := s.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: tenant, InitialBalanceMicros: int64(5 + i)})
		check(err)
		key = out.KeyInfo.KeyId
		if len(out.PlaintextKey) != 51 || !strings.HasPrefix(out.PlaintextKey, "fg_") {
			t.Fatal("invalid key")
		}
	}
	patch := &pb.UpdateAPIKeyRequest{KeyId: key, HasName: true, Name: "name", HasRevoked: true, Revoked: true, HasAllowedModels: true, AllowedModels: []string{"m"}, HasRpmLimit: true, RpmLimit: 3, HasTpmLimit: true, TpmLimit: 7}
	result, err := s.UpdateAPIKey(ctx, patch)
	check(err)
	if result.AuthVersion != 5 {
		t.Fatal(result)
	}
	patch.RpmLimit = -1
	if _, e := s.UpdateAPIKey(ctx, patch); e != ErrInvalid {
		t.Fatal(e)
	}
	if _, e := s.UpdateAPIKey(ctx, &pb.UpdateAPIKeyRequest{}); e != ErrNotFound {
		t.Fatal(e)
	}
	keys, err := s.ListAPIKeys(ctx, &pb.ListAPIKeysRequest{TenantId: "a"})
	check(err)
	if len(keys.Keys) != 2 || !strings.Contains(keys.String(), "name") {
		t.Fatal(keys)
	}
	tenants, err := s.ListTenants(ctx, &pb.ListTenantsRequest{})
	check(err)
	if len(tenants.Tenants) != 2 || tenants.Tenants[0].BalanceMicros != 5 || tenants.Tenants[0].ActiveKeyCount != 1 {
		t.Fatal(tenants)
	}
	check(s.SeedTenant("c", 0))
	check(s.SeedTenant("c", 10))
	if s.SeedTenant("", 0) != ErrInvalid {
		t.Fatal("tenant")
	}
	top := &pb.TopUpTenantRequest{TenantId: "c", TopupId: "x", AmountMicros: 8}
	for i := range 2 {
		out, e := s.TopUpTenant(ctx, top)
		check(e)
		if out.Applied != (i == 0) || out.AlreadyExists != (i != 0) || out.BalanceMicros != 8 {
			t.Fatal(out)
		}
		out.Topup.AmountMicros = 0
	}
	top.AmountMicros++
	if _, e := s.TopUpTenant(ctx, top); e != ErrConflict {
		t.Fatal(e)
	}
	top.TopupId = "y"
	_, err = s.TopUpTenant(ctx, top)
	check(err)
	top.TopupId = "z"
	top.AmountMicros = math.MaxInt64
	if _, e := s.TopUpTenant(ctx, top); e != ErrInvalid {
		t.Fatal(e)
	}
	top.TenantId = "d"
	if _, e := s.TopUpTenant(ctx, top); e != ErrNotFound {
		t.Fatal(e)
	}
	top.AmountMicros = 0
	if _, e := s.TopUpTenant(ctx, top); e != ErrInvalid {
		t.Fatal(e)
	}
	for _, limit := range []int32{0, 1, -1} {
		out, e := s.ListTopUps(ctx, &pb.ListTopUpsRequest{TenantId: "c", Limit: limit})
		if limit < 0 && e != ErrInvalid || limit >= 0 && len(out.Topups) != min(2, topupLimit(limit)) {
			t.Fatal(out, e)
		}
	}
	seed := testNode("a")
	change := &pb.UpsertUpstreamRequest{Upstream: testNode("b"), SeedIfEmpty: []*pb.UpstreamRecord{seed}}
	_, err = s.UpsertUpstream(ctx, change)
	check(err)
	change.Upstream.ApiKeyRef = ""
	change.Upstream.ExtraHeaders = nil
	change.KeepExistingApiKey = true
	change.KeepExistingHeaders = true
	node, err := s.UpsertUpstream(ctx, change)
	check(err)
	if !proto.Equal(node.Upstream, testNode("b")) {
		t.Fatal(node)
	}
	node.Upstream.Models[0] = "bad"
	list, err := s.ListUpstreams(ctx, &pb.ListUpstreamsRequest{})
	check(err)
	if len(list.Upstreams) != 2 || !proto.Equal(list.Upstreams[1], testNode("b")) {
		t.Fatal(list)
	}
	_, err = s.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: "b"})
	check(err)
	for name, want := range map[string]error{"a": ErrInvalid, "b": ErrNotFound} {
		if _, e := s.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: name}); e != want {
			t.Fatal(e)
		}
	}
	for _, u := range []*pb.UpstreamRecord{nil, {Name: " "}, {Name: "a", Enabled: false}} {
		if _, e := s.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: u}); e != ErrInvalid {
			t.Fatal(e)
		}
	}
	v, err := s.GetConfigVersions(ctx, &pb.GetConfigVersionsRequest{})
	check(err)
	if v.AuthVersion != 5 || v.UpstreamsVersion != 4 {
		t.Fatal(v)
	}
	_, err = s.IngestUsageBatch(ctx, []*UsageEvent{{RequestId: "1", TenantId: "a", Model: "a", StatusCode: 300, CacheStatus: "HIT"}, {RequestId: "2", TenantId: "b", Model: "b", StatusCode: 500, CreatedAtUnixMs: hourMS, TotalMs: 5}, {RequestId: "3", TenantId: "a", Model: "a", StatusCode: 200, TotalMs: 1}})
	check(err)
	out, err := s.GetUsageStats(ctx, &pb.GetUsageStatsRequest{})
	check(err)
	if out.Summary.AvgTotalMs != 2 || out.ByModel[0].Requests != 2 || out.ByBucket[1].Requests != 1 || out.Summary.CacheHits != 1 {
		t.Fatal(out)
	}
	out, err = s.GetUsageStats(ctx, &pb.GetUsageStatsRequest{TenantId: "b", FromUnixMs: 1})
	check(err)
	if out.Summary.ErrorRequests != 1 {
		t.Fatal(out)
	}
	if _, e := s.GetUsageStats(ctx, &pb.GetUsageStatsRequest{FromUnixMs: -1}); e != ErrInvalid {
		t.Fatal(e)
	}
}

type aggregateDB struct{ *scriptDB }
type aggregateRows struct {
	pgx.Rows
	more bool
}

func (d aggregateDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &aggregateRows{more: true}, nil
}

func (r *aggregateRows) Next() bool { more := r.more; r.more = false; return more }
func (r *aggregateRows) Close()     {}
func (r *aggregateRows) Err() error { return nil }
func (r *aggregateRows) Scan(dst ...any) error {
	return scanRow{"model", "provider", int64(0), int64(1), int64(1), int64(0), int64(3), int64(4), int64(7), int64(2), int64(5), int64(11)}.Scan(dst...)
}

func TestM7PGAdminTransactions(t *testing.T) {
	ctx := t.Context()
	db := &scriptDB{t: t}
	s := &PGStore{aggregateDB{db}}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	one, zero := int64(1), int64(0)
	key := &pb.APIKeyInfo{KeyId: "k", TenantId: "a"}
	db.writes = []string{"INSERT INTO tenants", "UPDATE api_keys", "UPDATE tenants", "INSERT INTO upstream_configs", "DELETE FROM upstream_configs"}
	db.reads = []scanRow{{one}, {one}, {[]*pb.APIKeyInfo{key}}, {"k", "", "", "a", false, zero, zero, []string{}, one}, {one}, {[]*pb.TenantInfo{{TenantId: "a"}}},
		{one, zero}, nil, {one}, {one, zero}, {"x", "a", one, "", one}, {[]*pb.TopUp{{TopupId: "x"}}}, {one, one}, {one, []*pb.UpstreamRecord{}},
		{one}, {one, []*pb.UpstreamRecord{}}, {one}, {one, []*pb.UpstreamRecord{testNode("a"), testNode("b")}}, {one}, {one, []*pb.UpstreamRecord{testNode("a")}}, nil}
	_, err := s.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: "a"})
	check(err)
	_, err = s.ListAPIKeys(ctx, &pb.ListAPIKeysRequest{})
	check(err)
	_, err = s.UpdateAPIKey(ctx, &pb.UpdateAPIKeyRequest{KeyId: "k", HasRevoked: true, Revoked: true})
	check(err)
	_, err = s.ListTenants(ctx, &pb.ListTenantsRequest{})
	check(err)
	for i := range 2 {
		out, e := s.TopUpTenant(ctx, &pb.TopUpTenantRequest{TenantId: "a", TopupId: "x", AmountMicros: one})
		check(e)
		if out.Applied != (i == 0) {
			t.Fatal(out)
		}
	}
	_, err = s.ListTopUps(ctx, &pb.ListTopUpsRequest{})
	check(err)
	_, err = s.GetConfigVersions(ctx, &pb.GetConfigVersionsRequest{})
	check(err)
	_, err = s.ListUpstreams(ctx, &pb.ListUpstreamsRequest{})
	check(err)
	_, err = s.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: testNode("a")})
	check(err)
	_, err = s.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: "b"})
	check(err)
	if _, err = s.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: "a"}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = s.TopUpTenant(ctx, &pb.TopUpTenantRequest{TenantId: "none", TopupId: "x", AmountMicros: 1}); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err = s.TopUpTenant(ctx, &pb.TopUpTenantRequest{}); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err = s.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{}); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err = s.ListTopUps(ctx, &pb.ListTopUpsRequest{Limit: -1}); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err = s.GetUsageStats(ctx, &pb.GetUsageStatsRequest{ToUnixMs: -1}); err != ErrInvalid {
		t.Fatal(err)
	}
	stats, err := s.GetUsageStats(ctx, &pb.GetUsageStatsRequest{})
	check(err)
	if stats.Summary.TotalTokens != 7 || stats.ByUpstream[0].Upstream != "provider" || len(db.reads)+len(db.writes) != 0 || db.rollbacks != 2 {
		t.Fatal(stats, db)
	}
}
