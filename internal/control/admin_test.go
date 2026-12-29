package control

import (
	"context"
	"net"
	"testing"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestM7AdminRPC(t *testing.T) {
	defer goleak.VerifyNone(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	db := ledger.NewMemStore()
	cert, key := loopbackIdentity(t)
	srv, err := NewServerWithOptions(db, ServerOptions{AuthToken: "local", TLSEnabled: true, TLSCertFile: cert, TLSKeyFile: key})
	check(err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	go srv.Serve(ln)
	defer Stop(ctx, srv)
	dial := func(token string) *Client {
		c, e := NewClientWithOptions(ln.Addr().String(), 3*time.Second, ClientOptions{AuthToken: token, TLSEnabled: true, TLSCAFile: cert, TLSServerName: "control.test"})
		check(e)
		return c
	}
	bad := dial("")
	defer bad.Close()
	if _, e := bad.ListUpstreams(ctx, &pb.ListUpstreamsRequest{}); status.Code(e) != codes.Unauthenticated {
		t.Fatal(e)
	}
	c := dial("local")
	defer c.Close()
	k, err := c.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: "a"})
	check(err)
	keys, err := c.ListAPIKeys(ctx, &pb.ListAPIKeysRequest{})
	check(err)
	if len(keys.Keys) != 1 {
		t.Fatal(keys)
	}
	_, err = c.UpdateAPIKey(ctx, &pb.UpdateAPIKeyRequest{KeyId: k.KeyInfo.KeyId, HasRevoked: true, Revoked: true})
	check(err)
	_, err = c.ListTenants(ctx, &pb.ListTenantsRequest{})
	check(err)
	_, err = c.TopUpTenant(ctx, &pb.TopUpTenantRequest{TenantId: "a", TopupId: "id", AmountMicros: 1})
	check(err)
	_, err = c.ListTopUps(ctx, &pb.ListTopUpsRequest{TenantId: "a"})
	check(err)
	_, err = c.GetUsageStats(ctx, &pb.GetUsageStatsRequest{})
	check(err)
	u := &pb.UpstreamRecord{Name: "n", ProviderType: "openai", BaseUrl: "https://example.org", Weight: 1, TimeoutMs: 10, Models: []string{"m"}, Enabled: true}
	_, err = c.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: u})
	check(err)
	if _, e := c.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: "n"}); e != ledger.ErrInvalid {
		t.Fatal(e)
	}
	watch, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	cleared, attempts, reports := 0, 0, 0
	Watch(watch, c, time.Millisecond, func() { cleared++ }, func(list *pb.ListUpstreamsResponse) error {
		attempts++
		if attempts == 1 {
			return ledger.ErrInvalid
		}
		if list.Version == 2 {
			cancel()
		}
		return nil
	}, func(error) { reports++ })
	if cleared != 1 || attempts != 2 || reports != 1 {
		t.Fatal(cleared, attempts, reports)
	}
}
