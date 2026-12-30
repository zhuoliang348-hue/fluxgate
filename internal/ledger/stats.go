package ledger

import (
	"cmp"
	"context"
	"slices"
	"strings"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
)

const hourMS = 3600000

// Reduce the same upstream/model/hour groups for both stores. Average only once,
// after summing durations, so unequal bucket sizes cannot skew the mean.
type usageGroup struct {
	model, upstream                                                         string
	bucket, n, success, hits, prompt, completion, tokens, cost, ttft, total int64
}

type usageStats struct {
	summary   pb.UsageSummary
	models    map[string]*pb.ModelUsage
	upstreams map[string]*pb.UpstreamUsage
	buckets   map[int64]*pb.UsageBucket
}

func newStats() *usageStats {
	return &usageStats{models: map[string]*pb.ModelUsage{}, upstreams: map[string]*pb.UpstreamUsage{}, buckets: map[int64]*pb.UsageBucket{}}
}

func (s *usageStats) add(g usageGroup) {
	v := &s.summary
	v.TotalRequests += g.n
	v.SuccessRequests += g.success
	v.ErrorRequests += g.n - g.success
	v.CacheHits += g.hits
	v.PromptTokens += g.prompt
	v.CompletionTokens += g.completion
	v.TotalTokens += g.tokens
	v.TotalCostMicros += g.cost
	v.AvgTtftMs += float64(g.ttft)
	v.AvgTotalMs += float64(g.total)
	m := s.models[g.model]
	if m == nil {
		m = &pb.ModelUsage{Model: g.model}
		s.models[g.model] = m
	}
	m.Requests += g.n
	m.ErrorRequests += g.n - g.success
	m.PromptTokens += g.prompt
	m.CompletionTokens += g.completion
	m.TotalTokens += g.tokens
	m.CostMicros += g.cost
	m.AvgTtftMs += float64(g.ttft)
	u := s.upstreams[g.upstream]
	if u == nil {
		u = &pb.UpstreamUsage{Upstream: g.upstream}
		s.upstreams[g.upstream] = u
	}
	u.Requests += g.n
	u.ErrorRequests += g.n - g.success
	u.PromptTokens += g.prompt
	u.CompletionTokens += g.completion
	u.TotalTokens += g.tokens
	u.CostMicros += g.cost
	u.AvgTtftMs += float64(g.ttft)
	b := s.buckets[g.bucket]
	if b == nil {
		b = &pb.UsageBucket{BucketUnixMs: g.bucket}
		s.buckets[g.bucket] = b
	}
	b.Requests += g.n
	b.TotalTokens += g.tokens
	b.CostMicros += g.cost
}

func (s *usageStats) result() *pb.GetUsageStatsResponse {
	v := &s.summary
	if v.TotalRequests > 0 {
		v.AvgTtftMs /= float64(v.TotalRequests)
		v.AvgTotalMs /= float64(v.TotalRequests)
	}
	out := &pb.GetUsageStatsResponse{Summary: v}
	for _, m := range s.models {
		m.AvgTtftMs /= float64(m.Requests)
		out.ByModel = append(out.ByModel, m)
	}
	for _, b := range s.buckets {
		out.ByBucket = append(out.ByBucket, b)
	}
	for _, u := range s.upstreams {
		u.AvgTtftMs /= float64(u.Requests)
		out.ByUpstream = append(out.ByUpstream, u)
	}
	slices.SortFunc(out.ByUpstream, func(a, b *pb.UpstreamUsage) int {
		return cmp.Or(cmp.Compare(b.CostMicros, a.CostMicros), cmp.Compare(b.Requests, a.Requests), strings.Compare(a.Upstream, b.Upstream))
	})
	slices.SortFunc(out.ByModel, func(a, b *pb.ModelUsage) int { return strings.Compare(a.Model, b.Model) })
	slices.SortFunc(out.ByBucket, func(a, b *pb.UsageBucket) int { return cmp.Compare(a.BucketUnixMs, b.BucketUnixMs) })
	return out
}

func validRange(q *pb.GetUsageStatsRequest) bool {
	return q.FromUnixMs >= 0 && q.ToUnixMs >= 0 && (q.ToUnixMs == 0 || q.FromUnixMs <= q.ToUnixMs)
}

func (s *MemStore) GetUsageStats(ctx context.Context, q *pb.GetUsageStatsRequest) (*pb.GetUsageStatsResponse, error) {
	if !validRange(q) {
		return nil, ErrInvalid
	}
	stats := newStats()
	s.mu.Lock()
	for _, e := range s.events {
		if q.TenantId != "" && q.TenantId != e.TenantId || q.Model != "" && q.Model != e.Model ||
			q.Upstream != "" && q.Upstream != e.Upstream || e.CreatedAtUnixMs < q.FromUnixMs || q.ToUnixMs != 0 && e.CreatedAtUnixMs >= q.ToUnixMs {
			continue
		}
		g := usageGroup{
			model: e.Model, bucket: e.CreatedAtUnixMs / hourMS * hourMS, n: 1, prompt: e.PromptTokens,
			completion: e.CompletionTokens, tokens: e.TotalTokens, cost: e.CostMicros, ttft: e.TtftMs,
			total: e.TotalMs, upstream: e.Upstream,
		}
		if e.StatusCode >= 200 && e.StatusCode < 400 {
			g.success = 1
		}
		if e.CacheStatus == "HIT" {
			g.hits = 1
		}
		stats.add(g)
	}
	s.mu.Unlock()
	return stats.result(), ctx.Err()
}

func (s *PGStore) GetUsageStats(ctx context.Context, q *pb.GetUsageStatsRequest) (*pb.GetUsageStatsResponse, error) {
	if !validRange(q) {
		return nil, ErrInvalid
	}
	rows, err := s.db.Query(ctx, `SELECT model,upstream,created_at_unix_ms/3600000*3600000,count(*),
 count(*) FILTER (WHERE status_code>=200 AND status_code<400), count(*) FILTER (WHERE cache_status='HIT'),
 sum(prompt_tokens)::bigint,sum(completion_tokens)::bigint,sum(total_tokens)::bigint,sum(cost_micros)::bigint,sum(ttft_ms)::bigint,sum(total_ms)::bigint
 FROM usage_events WHERE ($1='' OR tenant_id=$1) AND ($2='' OR model=$2)
 AND created_at_unix_ms >= $3 AND ($4::bigint=0 OR created_at_unix_ms < $4)
 AND ($5='' OR upstream=$5)
 GROUP BY 1,2,3`, q.TenantId, q.Model, q.FromUnixMs, q.ToUnixMs, q.Upstream)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	stats := newStats()
	for rows.Next() {
		var g usageGroup
		if err := rows.Scan(&g.model, &g.upstream, &g.bucket, &g.n, &g.success, &g.hits, &g.prompt, &g.completion, &g.tokens, &g.cost, &g.ttft, &g.total); err != nil {
			return nil, err
		}
		stats.add(g)
	}
	return stats.result(), rows.Err()
}
