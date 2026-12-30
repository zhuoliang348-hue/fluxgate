package ledger

import (
	"fmt"
	"testing"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
)

func TestM8UsageTies(t *testing.T) {
	db := NewMemStore()
	if err := db.SeedTenant("t", 0); err != nil {
		t.Fatal(err)
	}
	events := []*UsageEvent{}
	for i, u := range []string{"z", "b", "a", "x", "z"} {
		events = append(events, &UsageEvent{RequestId: fmt.Sprint(i), TenantId: "t", Upstream: u, Model: "m",
			CostMicros: []int64{1, 2, 2, 3, 1}[i], StatusCode: 200, CreatedAtUnixMs: int64(i) * hourMS})
	}
	if _, err := db.IngestUsageBatch(t.Context(), events); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetUsageStats(t.Context(), &pb.GetUsageStatsRequest{})
	if err != nil || len(got.ByUpstream) != 4 {
		t.Fatal(got, err)
	}
	for i, name := range []string{"x", "z", "a", "b"} {
		if got.ByUpstream[i].Upstream != name {
			t.Fatal(got.ByUpstream)
		}
	}
}
