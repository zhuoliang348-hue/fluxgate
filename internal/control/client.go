package control

import (
	"context"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Client struct {
	conn *grpc.ClientConn
	rpc  pb.ControlServiceClient
}

var _ ledger.Store = (*Client)(nil)

func NewClient(addr string, timeout time.Duration) (*Client, error) {
	return NewClientWithOptions(addr, timeout, ClientOptions{})
}

func NewClientWithOptions(addr string, timeout time.Duration, o ClientOptions) (*Client, error) {
	creds, err := transportCredentials(o, false)
	if err != nil {
		return nil, err
	}
	bounded := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		if o.AuthToken != "" {
			md, _ := metadata.FromOutgoingContext(ctx)
			if md == nil {
				md = metadata.MD{}
			}
			md.Set("authorization", "Bearer "+o.AuthToken)
			ctx = metadata.NewOutgoingContext(ctx, md)
		}
		err := invoke(ctx, method, req, reply, cc, opts...)
		switch status.Code(err) {
		case codes.NotFound:
			return ledger.ErrNotFound
		case codes.AlreadyExists:
			return ledger.ErrConflict
		case codes.InvalidArgument:
			return ledger.ErrInvalid
		}
		return err
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 5 * time.Minute, Timeout: 10 * time.Second}),
		grpc.WithChainUnaryInterceptor(bounded, observability.UnaryClient))
	if err != nil {
		return nil, err
	}
	return &Client{conn, pb.NewControlServiceClient(conn)}, nil
}

func (c *Client) Close() error { return c.conn.Close() }
func (c *Client) ValidateAPIKey(ctx context.Context, hash string) (ledger.Key, error) {
	r, err := c.rpc.ValidateAPIKey(ctx, &pb.ValidateAPIKeyRequest{KeyHash: hash})
	if err != nil {
		return ledger.Key{}, err
	}
	if !r.Valid && !r.Revoked {
		return ledger.Key{}, ledger.ErrNotFound
	}
	return ledger.Key{TenantID: r.TenantId, KeyID: r.KeyId, RPMLimit: r.RpmLimit, TPMLimit: r.TpmLimit, BalanceMicros: r.BalanceMicros, Revoked: r.Revoked, AllowedModels: r.AllowedModels}, nil
}

func (c *Client) Reserve(ctx context.Context, id, tenant, key, model string, estimate int64) (ledger.Result, error) {
	return c.ReserveWithTTL(ctx, id, tenant, key, model, estimate, 0)
}

func (c *Client) GetKeyPolicy(ctx context.Context, keyID string) (ledger.Key, error) {
	r, err := c.rpc.GetKeyPolicy(ctx, &pb.GetKeyPolicyRequest{KeyId: keyID})
	if err != nil {
		return ledger.Key{}, err
	}
	if !r.Found {
		return ledger.Key{}, ledger.ErrNotFound
	}
	return ledger.Key{TenantID: r.TenantId, KeyID: r.KeyId, RPMLimit: r.RpmLimit, TPMLimit: r.TpmLimit, AllowedModels: r.AllowedModels, Revoked: r.Revoked}, nil
}

func (c *Client) ExpireReservations(ctx context.Context, before time.Time, limit int) (int64, error) {
	r, err := c.rpc.ExpireReservations(ctx, &pb.ExpireReservationsRequest{BeforeUnixMs: before.UnixMilli(), Limit: int64(limit)})
	return r.GetExpired(), err
}

func (c *Client) ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (ledger.Result, error) {
	var ms int64
	if ttl > 0 {
		ms = 1 + (ttl - 1).Milliseconds()
	}
	r, err := c.rpc.ReserveQuota(ctx, &pb.ReserveQuotaRequest{RequestId: id, TenantId: tenant, KeyId: key, Model: model, EstimatedMicros: estimate, TtlMs: ms})
	if r.GetErrorCode() == "insufficient_quota" {
		err = ledger.ErrInsufficientQuota
	}
	return ledger.Result{Reserved: r.GetReserved(), AlreadyExists: r.GetAlreadyExists(), RemainingBalanceMicros: r.GetRemainingBalanceMicros()}, err
}

func (c *Client) Settle(ctx context.Context, id string, actual, prompt, completion int64) (ledger.Result, error) {
	r, err := c.rpc.SettleQuota(ctx, &pb.SettleQuotaRequest{RequestId: id, ActualMicros: actual, PromptTokens: prompt, CompletionTokens: completion})
	return ledger.Result{Settled: r.GetSettled(), RefundedMicros: r.GetRefundedMicros(), ExtraChargedMicros: r.GetExtraChargedMicros(), RemainingBalanceMicros: r.GetRemainingBalanceMicros()}, err
}

func (c *Client) Refund(ctx context.Context, id, reason string) (ledger.Result, error) {
	r, err := c.rpc.RefundQuota(ctx, &pb.RefundQuotaRequest{RequestId: id, Reason: reason})
	return ledger.Result{Refunded: r.GetRefunded(), RefundedMicros: r.GetRefundedMicros(), RemainingBalanceMicros: r.GetRemainingBalanceMicros()}, err
}

func (c *Client) GetTenantBalance(ctx context.Context, tenant string) (ledger.Balance, error) {
	r, err := c.rpc.GetTenantBalance(ctx, &pb.GetTenantBalanceRequest{TenantId: tenant})
	return ledger.Balance{BalanceMicros: r.GetBalanceMicros(), ReservedMicros: r.GetReservedMicros(), TotalSettledMicros: r.GetTotalSettledMicros(), UsageEventCount: r.GetUsageEventCount()}, err
}

func (c *Client) IngestUsageBatch(ctx context.Context, events []*ledger.UsageEvent) (int64, error) {
	r, err := c.rpc.IngestUsageBatch(ctx, &pb.IngestUsageBatchRequest{Events: events})
	return r.GetInserted(), err
}
