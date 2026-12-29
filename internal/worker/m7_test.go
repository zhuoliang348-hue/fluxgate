package worker

import (
	"context"
	"testing"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
)

func TestM7WorkerSync(t *testing.T) {
	f := setup(t)
	f.Config.Control.SyncInterval = 5 * time.Millisecond
	f.Metrics = observability.NewRegistry(nil, nil, nil)
	if _, err := f.policy(t.Context(), "key"); err != nil {
		t.Fatal(err)
	}
	db := f.Ledger.(ledger.AdminStore)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	defer func() { cancel(); <-done }()
	_, err := db.UpdateAPIKey(ctx, &pb.UpdateAPIKeyRequest{KeyId: "key", HasRevoked: true, Revoked: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: &pb.UpstreamRecord{Name: "new", ProviderType: "openai", BaseUrl: "https://example.org", Weight: 1, Enabled: true, Models: []string{"new"}, TimeoutMs: 5000}})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		p, e := f.policy(ctx, "key")
		if e == nil && p.Revoked && f.routes().Models()[0] == "new" {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("worker did not synchronize")
}
