package ledger

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"slices"
	"strings"
	"unicode"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/upstream"
	"google.golang.org/protobuf/proto"
)

// AdminStore is optional for data-plane-only stores. Its typed messages also
// form the private control protocol. Never serialize UpstreamRecord to HTTP.
type AdminStore interface {
	Store
	CreateAPIKey(context.Context, *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error)
	ListAPIKeys(context.Context, *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error)
	UpdateAPIKey(context.Context, *pb.UpdateAPIKeyRequest) (*pb.UpdateAPIKeyResponse, error)
	ListTenants(context.Context, *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error)
	TopUpTenant(context.Context, *pb.TopUpTenantRequest) (*pb.TopUpTenantResponse, error)
	ListTopUps(context.Context, *pb.ListTopUpsRequest) (*pb.ListTopUpsResponse, error)
	GetUsageStats(context.Context, *pb.GetUsageStatsRequest) (*pb.GetUsageStatsResponse, error)
	GetConfigVersions(context.Context, *pb.GetConfigVersionsRequest) (*pb.GetConfigVersionsResponse, error)
	ListUpstreams(context.Context, *pb.ListUpstreamsRequest) (*pb.ListUpstreamsResponse, error)
	UpsertUpstream(context.Context, *pb.UpsertUpstreamRequest) (*pb.UpsertUpstreamResponse, error)
	DeleteUpstream(context.Context, *pb.DeleteUpstreamRequest) (*pb.DeleteUpstreamResponse, error)
}

var _ AdminStore = (*MemStore)(nil)
var _ AdminStore = (*PGStore)(nil)

type keyMetadata struct {
	name, prefix string
	created      int64
}

type adminState struct {
	metadata                      map[string]keyMetadata
	topups                        map[string]*pb.TopUp
	upstreams                     []*pb.UpstreamRecord
	authVersion, upstreamsVersion int64
}

func newAdminState() adminState {
	return adminState{metadata: make(map[string]keyMetadata), topups: make(map[string]*pb.TopUp), authVersion: 1, upstreamsVersion: 1}
}

func validID(v string) bool {
	return v != "" && strings.TrimSpace(v) == v && !strings.ContainsFunc(v, unicode.IsControl)
}

func validPolicy(k *pb.APIKeyInfo) bool {
	if !validID(k.TenantId) || strings.ContainsFunc(k.Name, unicode.IsControl) || k.RpmLimit < 0 || k.TpmLimit < 0 || k.RpmLimit > 1e10 || k.TpmLimit > 1e10 {
		return false
	}
	for _, v := range k.AllowedModels {
		if !validID(v) {
			return false
		}
	}
	return true
}

func issue(in *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, string, error) {
	k := &pb.APIKeyInfo{
		TenantId: in.TenantId, KeyId: "key_" + rand.Text(), Name: in.Name, RpmLimit: in.RpmLimit,
		TpmLimit: in.TpmLimit, AllowedModels: slices.Clone(in.AllowedModels),
	}
	if in.InitialBalanceMicros < 0 || !validPolicy(k) {
		return nil, "", ErrInvalid
	}
	var raw [24]byte
	rand.Read(raw[:])
	plain := "fg_" + hex.EncodeToString(raw[:])
	k.KeyPrefix = plain[:9] + "..."
	hash := sha256.Sum256([]byte(plain))
	return &pb.CreateAPIKeyResponse{KeyInfo: k, PlaintextKey: plain}, hex.EncodeToString(hash[:]), nil
}

func patchKey(k *pb.APIKeyInfo, in *pb.UpdateAPIKeyRequest) error {
	if in.HasRevoked {
		k.Revoked = in.Revoked
	}
	if in.HasRpmLimit {
		k.RpmLimit = in.RpmLimit
	}
	if in.HasTpmLimit {
		k.TpmLimit = in.TpmLimit
	}
	if in.HasAllowedModels {
		k.AllowedModels = slices.Clone(in.AllowedModels)
	}
	if in.HasName {
		k.Name = in.Name
	}
	if !validPolicy(k) || !(in.HasRevoked || in.HasRpmLimit || in.HasTpmLimit || in.HasAllowedModels || in.HasName) {
		return ErrInvalid
	}
	return nil
}

func (s *MemStore) saveKey(hash string, k *pb.APIKeyInfo) {
	s.ids[k.KeyId] = hash
	s.keys[hash] = Key{
		TenantID: k.TenantId, KeyID: k.KeyId, RPMLimit: k.RpmLimit, TPMLimit: k.TpmLimit,
		Revoked: k.Revoked, AllowedModels: slices.Clone(k.AllowedModels),
	}
	s.metadata[k.KeyId] = keyMetadata{k.Name, k.KeyPrefix, k.CreatedAtUnixMs}
	s.authVersion++
}

func (s *MemStore) info(k Key) *pb.APIKeyInfo {
	m := s.metadata[k.KeyID]
	return &pb.APIKeyInfo{
		KeyId: k.KeyID, KeyPrefix: m.prefix, Name: m.name, TenantId: k.TenantID, Revoked: k.Revoked,
		RpmLimit: k.RPMLimit, TpmLimit: k.TPMLimit, AllowedModels: slices.Clone(k.AllowedModels),
		CreatedAtUnixMs: m.created,
	}
}

func (s *MemStore) CreateAPIKey(ctx context.Context, in *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error) {
	out, hash, err := issue(in)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.tenants[in.TenantId] == nil {
		s.tenants[in.TenantId] = &Balance{BalanceMicros: in.InitialBalanceMicros}
	}
	out.KeyInfo.CreatedAtUnixMs = s.now().UnixMilli()
	s.saveKey(hash, out.KeyInfo)
	return out, nil
}

func (s *MemStore) ListAPIKeys(ctx context.Context, in *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := new(pb.ListAPIKeysResponse)
	for _, k := range s.keys {
		if in.TenantId == "" || k.TenantID == in.TenantId {
			out.Keys = append(out.Keys, s.info(k))
		}
	}
	slices.SortFunc(out.Keys, func(a, b *pb.APIKeyInfo) int { return strings.Compare(a.KeyId, b.KeyId) })
	return out, ctx.Err()
}

func (s *MemStore) UpdateAPIKey(ctx context.Context, in *pb.UpdateAPIKeyRequest) (*pb.UpdateAPIKeyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hash, ok := s.ids[in.KeyId]
	if !ok {
		return nil, ErrNotFound
	}
	k := s.info(s.keys[hash])
	if err := patchKey(k, in); err != nil {
		return nil, err
	}
	s.saveKey(hash, k)
	return &pb.UpdateAPIKeyResponse{KeyInfo: k, AuthVersion: s.authVersion}, nil
}

func (s *MemStore) ListTenants(ctx context.Context, _ *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := new(pb.ListTenantsResponse)
	counts := map[string]int64{}
	for _, k := range s.keys {
		if !k.Revoked {
			counts[k.TenantID]++
		}
	}
	for id, b := range s.tenants {
		out.Tenants = append(out.Tenants, &pb.TenantInfo{
			TenantId: id, BalanceMicros: b.BalanceMicros, ReservedMicros: b.ReservedMicros,
			TotalSettledMicros: b.TotalSettledMicros, UsageEventCount: b.UsageEventCount,
			ActiveKeyCount: counts[id],
		})
	}
	slices.SortFunc(out.Tenants, func(a, b *pb.TenantInfo) int { return strings.Compare(a.TenantId, b.TenantId) })
	return out, ctx.Err()
}

func validTopUp(in *pb.TopUpTenantRequest) bool {
	return validID(in.TopupId) && validID(in.TenantId) && in.AmountMicros > 0
}

func credit(in *pb.TopUpTenantRequest, balance, held int64, old *pb.TopUp, created int64) (*pb.TopUpTenantResponse, error) {
	if old != nil {
		if old.TenantId != in.TenantId || old.AmountMicros != in.AmountMicros {
			return nil, ErrConflict
		}
		return &pb.TopUpTenantResponse{AlreadyExists: true, BalanceMicros: balance, Topup: proto.CloneOf(old)}, nil
	}
	// Keep enough headroom to refund every outstanding reservation.
	if in.AmountMicros > math.MaxInt64-balance-held {
		return nil, ErrInvalid
	}
	receipt := &pb.TopUp{TopupId: in.TopupId, TenantId: in.TenantId, AmountMicros: in.AmountMicros, Note: in.Note, CreatedAtUnixMs: created}
	return &pb.TopUpTenantResponse{Applied: true, BalanceMicros: balance + in.AmountMicros, Topup: receipt}, nil
}

func (s *MemStore) TopUpTenant(ctx context.Context, in *pb.TopUpTenantRequest) (*pb.TopUpTenantResponse, error) {
	if !validTopUp(in) {
		return nil, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b := s.tenants[in.TenantId]
	if b == nil {
		return nil, ErrNotFound
	}
	out, err := credit(in, b.BalanceMicros, b.ReservedMicros, s.topups[in.TopupId], s.now().UnixMilli())
	if err == nil && out.Applied {
		b.BalanceMicros = out.BalanceMicros
		s.topups[in.TopupId] = proto.CloneOf(out.Topup)
	}
	return out, err
}

func topupLimit(n int32) int {
	if n == 0 {
		return 100
	}
	return min(int(n), 1000)
}

func (s *MemStore) ListTopUps(ctx context.Context, in *pb.ListTopUpsRequest) (*pb.ListTopUpsResponse, error) {
	if in.Limit < 0 {
		return nil, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := new(pb.ListTopUpsResponse)
	for _, v := range s.topups {
		if v.TenantId == in.TenantId {
			out.Topups = append(out.Topups, proto.CloneOf(v))
		}
	}
	slices.SortFunc(out.Topups, func(a, b *pb.TopUp) int {
		return cmp.Or(cmp.Compare(b.CreatedAtUnixMs, a.CreatedAtUnixMs), strings.Compare(a.TopupId, b.TopupId))
	})
	out.Topups = out.Topups[:min(len(out.Topups), topupLimit(in.Limit))]
	return out, ctx.Err()
}

func (s *MemStore) GetConfigVersions(ctx context.Context, _ *pb.GetConfigVersionsRequest) (*pb.GetConfigVersionsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.GetConfigVersionsResponse{UpstreamsVersion: s.upstreamsVersion, AuthVersion: s.authVersion}, ctx.Err()
}

func (s *MemStore) ListUpstreams(ctx context.Context, _ *pb.ListUpstreamsRequest) (*pb.ListUpstreamsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return proto.CloneOf(&pb.ListUpstreamsResponse{Version: s.upstreamsVersion, Upstreams: s.upstreams}), ctx.Err()
}

type topologyChange struct {
	put *pb.UpsertUpstreamRequest
	del *pb.DeleteUpstreamRequest
}

// Apply seed and edit as one mutation. The caller holds the metadata row
// lock (or the in-memory mutex) until the version and records are committed.
func (c topologyChange) apply(current []*pb.UpstreamRecord) ([]*pb.UpstreamRecord, *pb.UpstreamRecord, error) {
	seed := c.put.GetSeedIfEmpty()
	if c.del != nil {
		seed = c.del.SeedIfEmpty
	}
	if len(current) == 0 {
		current = seed
	}
	items := make(map[string]*pb.UpstreamRecord)
	for _, u := range current {
		if u == nil || items[u.Name] != nil {
			return nil, nil, ErrInvalid
		}
		items[u.Name] = proto.CloneOf(u)
	}
	var updated *pb.UpstreamRecord
	if c.del != nil {
		if items[c.del.Name] == nil {
			return nil, nil, ErrNotFound
		}
		delete(items, c.del.Name)
	} else {
		if c.put.GetUpstream() == nil {
			return nil, nil, ErrInvalid
		}
		updated = proto.CloneOf(c.put.Upstream)
		if old := items[updated.Name]; old != nil {
			if c.put.KeepExistingApiKey {
				updated.ApiKeyRef = old.ApiKeyRef
			}
			if c.put.KeepExistingHeaders {
				updated.ExtraHeaders = old.ExtraHeaders
			}
			if c.put.KeepExistingBillingCredentials {
				updated.BillingAccessKeyIdRef = old.BillingAccessKeyIdRef
				updated.BillingAccessKeySecretRef = old.BillingAccessKeySecretRef
			}
		}
		items[updated.Name] = updated
	}
	var out []*pb.UpstreamRecord
	var cfgs []upstream.UpstreamConfig
	for _, u := range items {
		if !validID(u.Name) || strings.ContainsAny(u.ApiKeyRef, "\r\n\x00") {
			return nil, nil, ErrInvalid
		}
		cfgs = append(cfgs, upstream.FromRecord(u))
		out = append(out, u)
	}
	if upstream.Validate(cfgs) != nil {
		return nil, nil, ErrInvalid
	}
	slices.SortFunc(out, func(a, b *pb.UpstreamRecord) int { return strings.Compare(a.Name, b.Name) })
	return out, proto.CloneOf(updated), nil
}

func (s *MemStore) change(ctx context.Context, c topologyChange) (*pb.UpsertUpstreamResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next, u, err := c.apply(s.upstreams)
	if err != nil {
		return nil, err
	}
	s.upstreams = next
	s.upstreamsVersion++
	return &pb.UpsertUpstreamResponse{Version: s.upstreamsVersion, Upstream: u}, nil
}

func (s *MemStore) UpsertUpstream(ctx context.Context, in *pb.UpsertUpstreamRequest) (*pb.UpsertUpstreamResponse, error) {
	return s.change(ctx, topologyChange{put: in})
}

func (s *MemStore) DeleteUpstream(ctx context.Context, in *pb.DeleteUpstreamRequest) (*pb.DeleteUpstreamResponse, error) {
	out, err := s.change(ctx, topologyChange{del: in})
	if err != nil {
		return nil, err
	}
	return &pb.DeleteUpstreamResponse{Version: out.Version}, nil
}
