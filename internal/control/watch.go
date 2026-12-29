package control

import (
	"context"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/ledger"
)

// Watch retries failed snapshots without advancing the observed version.
// An empty table preserves the initial static configuration.
func Watch(ctx context.Context, store ledger.AdminStore, interval time.Duration, invalidate func(), apply func(*pb.ListUpstreamsResponse) error, report func(error)) {
	var auth, routes int64
	poll := func() error {
		v, err := store.GetConfigVersions(ctx, &pb.GetConfigVersionsRequest{})
		if err != nil {
			return err
		}
		if v.AuthVersion != auth {
			invalidate()
			auth = v.AuthVersion
		}
		if v.UpstreamsVersion == routes {
			return nil
		}
		list, err := store.ListUpstreams(ctx, &pb.ListUpstreamsRequest{})
		if err != nil {
			return err
		}
		if len(list.Upstreams) > 0 {
			if err := apply(list); err != nil {
				return err
			}
		}
		routes = list.Version
		return nil
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		if err := poll(); err != nil && ctx.Err() == nil {
			report(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
