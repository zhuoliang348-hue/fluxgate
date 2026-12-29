// Package control exposes the ledger through a private gRPC control plane.
package control

import (
	"context"
	"errors"
	"math"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type service struct {
	pb.UnimplementedControlServiceServer
	store ledger.Store
}

func NewServer(store ledger.Store) *grpc.Server {
	return NewTracedServer(store, nil)
}

func NewTracedServer(store ledger.Store, tracing *observability.Tracing) *grpc.Server {
	srv, _ := NewServerWithOptions(store, ServerOptions{Tracing: tracing})
	return srv
}

func NewServerWithOptions(store ledger.Store, opts ServerOptions) (*grpc.Server, error) {
	creds, err := transportCredentials(config.ControlConfig{
		AuthToken: opts.AuthToken, TLSEnabled: opts.TLSEnabled,
		TLSCertFile: opts.TLSCertFile, TLSKeyFile: opts.TLSKeyFile, TLSCAFile: opts.TLSCAFile,
	}, true)
	if err != nil {
		return nil, err
	}
	options := []grpc.ServerOption{grpc.ChainUnaryInterceptor(authenticate(opts.AuthToken), opts.Tracing.UnaryServer)}
	if opts.TLSEnabled {
		options = append(options, grpc.Creds(creds))
	}
	srv := grpc.NewServer(options...)
	pb.RegisterControlServiceServer(srv, &service{store: store})
	h := health.NewServer()
	h.SetServingStatus(pb.ControlService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, h)
	return srv, nil
}

func Stop(ctx context.Context, s *grpc.Server) {
	done := make(chan struct{})
	go func() { s.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		s.Stop()
		<-done
	}
}

func rpcError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ledger.ErrInvalid):
		return status.Error(codes.InvalidArgument, "invalid ledger arguments")
	case errors.Is(err, ledger.ErrConflict):
		return status.Error(codes.AlreadyExists, "conflicting identity")
	case errors.Is(err, ledger.ErrNotFound):
		return status.Error(codes.NotFound, "record not found")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Unavailable, "ledger unavailable")
	}
}

func (s *service) ValidateAPIKey(ctx context.Context, in *pb.ValidateAPIKeyRequest) (*pb.ValidateAPIKeyResponse, error) {
	k, err := s.store.ValidateAPIKey(ctx, in.KeyHash)
	if errors.Is(err, ledger.ErrNotFound) {
		return &pb.ValidateAPIKeyResponse{}, nil
	}
	if err != nil {
		return nil, rpcError(err)
	}
	return &pb.ValidateAPIKeyResponse{Valid: !k.Revoked, Revoked: k.Revoked, TenantId: k.TenantID, KeyId: k.KeyID, RpmLimit: k.RPMLimit, TpmLimit: k.TPMLimit, BalanceMicros: k.BalanceMicros, AllowedModels: k.AllowedModels}, nil
}

func (s *service) GetKeyPolicy(ctx context.Context, in *pb.GetKeyPolicyRequest) (*pb.GetKeyPolicyResponse, error) {
	k, err := s.store.GetKeyPolicy(ctx, in.KeyId)
	if errors.Is(err, ledger.ErrNotFound) {
		return &pb.GetKeyPolicyResponse{}, nil
	}
	if err != nil {
		return nil, rpcError(err)
	}
	return &pb.GetKeyPolicyResponse{Found: true, Revoked: k.Revoked, TenantId: k.TenantID, KeyId: k.KeyID, RpmLimit: k.RPMLimit, TpmLimit: k.TPMLimit, AllowedModels: k.AllowedModels}, nil
}

func (s *service) ExpireReservations(ctx context.Context, in *pb.ExpireReservationsRequest) (*pb.ExpireReservationsResponse, error) {
	if in.Limit <= 0 || in.Limit > math.MaxInt {
		return nil, rpcError(ledger.ErrInvalid)
	}
	n, err := s.store.ExpireReservations(ctx, time.UnixMilli(in.BeforeUnixMs), int(in.Limit))
	return &pb.ExpireReservationsResponse{Expired: n}, rpcError(err)
}

func (s *service) ReserveQuota(ctx context.Context, in *pb.ReserveQuotaRequest) (*pb.ReserveQuotaResponse, error) {
	ttl := ledger.DefaultReservationTTL
	if in.TtlMs > math.MaxInt64/int64(time.Millisecond) {
		return nil, rpcError(ledger.ErrInvalid)
	}
	if in.TtlMs > 0 {
		ttl = time.Duration(in.TtlMs) * time.Millisecond
	}
	r, err := s.store.ReserveWithTTL(ctx, in.RequestId, in.TenantId, in.KeyId, in.Model, in.EstimatedMicros, ttl)
	out := &pb.ReserveQuotaResponse{Reserved: r.Reserved, AlreadyExists: r.AlreadyExists, RemainingBalanceMicros: r.RemainingBalanceMicros}
	if errors.Is(err, ledger.ErrInsufficientQuota) {
		out.ErrorCode = "insufficient_quota"
		return out, nil
	}
	return out, rpcError(err)
}

func (s *service) SettleQuota(ctx context.Context, in *pb.SettleQuotaRequest) (*pb.SettleQuotaResponse, error) {
	r, err := s.store.Settle(ctx, in.RequestId, in.ActualMicros, in.PromptTokens, in.CompletionTokens)
	return &pb.SettleQuotaResponse{Settled: r.Settled, RefundedMicros: r.RefundedMicros, ExtraChargedMicros: r.ExtraChargedMicros, RemainingBalanceMicros: r.RemainingBalanceMicros}, rpcError(err)
}

func (s *service) RefundQuota(ctx context.Context, in *pb.RefundQuotaRequest) (*pb.RefundQuotaResponse, error) {
	r, err := s.store.Refund(ctx, in.RequestId, in.Reason)
	return &pb.RefundQuotaResponse{Refunded: r.Refunded, RefundedMicros: r.RefundedMicros, RemainingBalanceMicros: r.RemainingBalanceMicros}, rpcError(err)
}

func (s *service) IngestUsageBatch(ctx context.Context, in *pb.IngestUsageBatchRequest) (*pb.IngestUsageBatchResponse, error) {
	n, err := s.store.IngestUsageBatch(ctx, in.Events)
	return &pb.IngestUsageBatchResponse{Inserted: n}, rpcError(err)
}

func (s *service) GetTenantBalance(ctx context.Context, in *pb.GetTenantBalanceRequest) (*pb.GetTenantBalanceResponse, error) {
	b, err := s.store.GetTenantBalance(ctx, in.TenantId)
	return &pb.GetTenantBalanceResponse{BalanceMicros: b.BalanceMicros, ReservedMicros: b.ReservedMicros, TotalSettledMicros: b.TotalSettledMicros, UsageEventCount: b.UsageEventCount}, rpcError(err)
}
