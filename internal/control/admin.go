package control

import (
	"context"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ ledger.AdminStore = (*Client)(nil)

func adminRPC[I, O any](ctx context.Context, s *service, in *I, fn func(ledger.AdminStore, context.Context, *I) (*O, error)) (*O, error) {
	store, ok := s.store.(ledger.AdminStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "admin store unavailable")
	}
	out, err := fn(store, ctx, in)
	return out, rpcError(err)
}

func (s *service) CreateAPIKey(ctx context.Context, in *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.CreateAPIKey)
}

func (c *Client) CreateAPIKey(ctx context.Context, in *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error) {
	return c.rpc.CreateAPIKey(ctx, in)
}

func (s *service) ListAPIKeys(ctx context.Context, in *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.ListAPIKeys)
}

func (c *Client) ListAPIKeys(ctx context.Context, in *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error) {
	return c.rpc.ListAPIKeys(ctx, in)
}

func (s *service) UpdateAPIKey(ctx context.Context, in *pb.UpdateAPIKeyRequest) (*pb.UpdateAPIKeyResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.UpdateAPIKey)
}

func (c *Client) UpdateAPIKey(ctx context.Context, in *pb.UpdateAPIKeyRequest) (*pb.UpdateAPIKeyResponse, error) {
	return c.rpc.UpdateAPIKey(ctx, in)
}

func (s *service) ListTenants(ctx context.Context, in *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.ListTenants)
}

func (c *Client) ListTenants(ctx context.Context, in *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	return c.rpc.ListTenants(ctx, in)
}

func (s *service) TopUpTenant(ctx context.Context, in *pb.TopUpTenantRequest) (*pb.TopUpTenantResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.TopUpTenant)
}

func (c *Client) TopUpTenant(ctx context.Context, in *pb.TopUpTenantRequest) (*pb.TopUpTenantResponse, error) {
	return c.rpc.TopUpTenant(ctx, in)
}

func (s *service) ListTopUps(ctx context.Context, in *pb.ListTopUpsRequest) (*pb.ListTopUpsResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.ListTopUps)
}

func (c *Client) ListTopUps(ctx context.Context, in *pb.ListTopUpsRequest) (*pb.ListTopUpsResponse, error) {
	return c.rpc.ListTopUps(ctx, in)
}

func (s *service) GetUsageStats(ctx context.Context, in *pb.GetUsageStatsRequest) (*pb.GetUsageStatsResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.GetUsageStats)
}

func (c *Client) GetUsageStats(ctx context.Context, in *pb.GetUsageStatsRequest) (*pb.GetUsageStatsResponse, error) {
	return c.rpc.GetUsageStats(ctx, in)
}

func (s *service) GetConfigVersions(ctx context.Context, in *pb.GetConfigVersionsRequest) (*pb.GetConfigVersionsResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.GetConfigVersions)
}

func (c *Client) GetConfigVersions(ctx context.Context, in *pb.GetConfigVersionsRequest) (*pb.GetConfigVersionsResponse, error) {
	return c.rpc.GetConfigVersions(ctx, in)
}

func (s *service) ListUpstreams(ctx context.Context, in *pb.ListUpstreamsRequest) (*pb.ListUpstreamsResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.ListUpstreams)
}

func (c *Client) ListUpstreams(ctx context.Context, in *pb.ListUpstreamsRequest) (*pb.ListUpstreamsResponse, error) {
	return c.rpc.ListUpstreams(ctx, in)
}

func (s *service) UpsertUpstream(ctx context.Context, in *pb.UpsertUpstreamRequest) (*pb.UpsertUpstreamResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.UpsertUpstream)
}

func (c *Client) UpsertUpstream(ctx context.Context, in *pb.UpsertUpstreamRequest) (*pb.UpsertUpstreamResponse, error) {
	return c.rpc.UpsertUpstream(ctx, in)
}

func (s *service) DeleteUpstream(ctx context.Context, in *pb.DeleteUpstreamRequest) (*pb.DeleteUpstreamResponse, error) {
	return adminRPC(ctx, s, in, ledger.AdminStore.DeleteUpstream)
}

func (c *Client) DeleteUpstream(ctx context.Context, in *pb.DeleteUpstreamRequest) (*pb.DeleteUpstreamResponse, error) {
	return c.rpc.DeleteUpstream(ctx, in)
}
