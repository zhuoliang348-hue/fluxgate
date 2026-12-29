// Package queue implements a leased FIFO queue in a single Redis keyspace.
package queue

import (
	"context"
	"embed"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/*.lua lua/common.inc
var scripts embed.FS

func script(name string) *redis.Script {
	common, err := scripts.ReadFile("lua/common.inc")
	if err != nil {
		panic(err)
	}
	body, err := scripts.ReadFile("lua/" + name + ".lua")
	if err != nil {
		panic(err)
	}
	return redis.NewScript(string(common) + "\n" + string(body))
}

var (
	enqueue    = script("enqueue")
	promote    = script("promote")
	claim      = script("claim")
	renew      = script("renew")
	ack        = script("ack")
	nack       = script("nack")
	deferTask  = script("defer")
	reclaim    = script("reclaim")
	ErrInvalid = errors.New("invalid queue arguments")
)

const (
	DefaultPrefix = "fluxgate:q:"
	Deferred      = "deferred"
	Retry         = "retry"
	Dead          = "dead"
	Fenced        = "fenced"
)

type Task struct {
	ID           string `redis:"id"`
	Payload      string `redis:"payload"`
	Priority     string `redis:"priority"`
	State        string `redis:"state"`
	Attempt      int    `redis:"attempt"`
	MaxRetries   int    `redis:"max_retries"`
	WorkerID     string `redis:"worker_id"`
	Token        int64  `redis:"lease_token"`
	LeaseUntilMS int64  `redis:"lease_until_ms"`
	ReclaimCount int    `redis:"reclaim_count"`
	LastError    string `redis:"last_error"`
	CreatedAtMS  int64  `redis:"created_at_ms"`
	UpdatedAtMS  int64  `redis:"updated_at_ms"`
	DeadAtMS     int64  `redis:"dead_at_ms"`
	Generation   int    `redis:"generation"`
	ErrorCode    string `redis:"error_code"`
	StatusCode   int    `redis:"status_code"`
	Upstream     string `redis:"upstream"`
}

type Lease struct {
	TaskID, WorkerID string
	Token            int64
	Attempt          int
	LeaseUntil       time.Time
}

type Queue struct {
	db        redis.UniversalClient
	prefix    string
	clock     func() time.Time
	retention time.Duration
}

type Options struct {
	Prefix    string
	Clock     func() time.Time // nil uses Redis TIME
	Retention time.Duration
}

func New(db redis.UniversalClient, opts Options) *Queue {
	if opts.Prefix == "" {
		opts.Prefix = DefaultPrefix
	}
	if opts.Retention < time.Millisecond {
		opts.Retention = 24 * time.Hour
	}
	return &Queue{db, opts.Prefix, opts.Clock, opts.Retention}
}

func (q *Queue) run(ctx context.Context, s *redis.Script, keys []string, id string, args ...any) *redis.Cmd {
	var now any = ""
	if q.clock != nil {
		now = q.clock().UnixMilli()
	}
	return s.Run(ctx, q.db, keys, append([]any{q.prefix, now, id}, args...)...)
}

func ValidPriority(p string) bool { return p == "default" || p == "high" || p == "low" }

func delayMS(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return 1 + (d - 1).Milliseconds()
}

// Enqueue returns true if the id already existed. Retries never replace the payload.
func (q *Queue) Enqueue(ctx context.Context, t Task, delay time.Duration) (alreadyExists bool, err error) {
	if t.Priority == "" {
		t.Priority = "default"
	}
	if t.ID == "" || !ValidPriority(t.Priority) || t.MaxRetries < 1 {
		return false, ErrInvalid
	}
	n, err := q.run(ctx, enqueue, nil, t.ID, "new", t.Payload, t.Priority, t.MaxRetries, delayMS(delay)).Int()
	return n == 1, err
}

func (q *Queue) Promote(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, ErrInvalid
	}
	return q.run(ctx, promote, nil, "", limit).Int()
}

// Claim returns a nil task on an empty poll. Callers can rotate the order.
func (q *Queue) Claim(ctx context.Context, worker string, ttl time.Duration, order ...string) (*Task, Lease, error) {
	if worker == "" || ttl < time.Millisecond {
		return nil, Lease{}, ErrInvalid
	}
	if len(order) == 0 {
		order = []string{"high", "default", "low"}
	}
	keys := make([]string, len(order))
	for i, p := range order {
		if !ValidPriority(p) {
			return nil, Lease{}, ErrInvalid
		}
		keys[i] = q.prefix + "ready:" + p
	}
	fields, err := q.run(ctx, claim, keys, "", worker, ttl.Milliseconds()).StringSlice()
	if err != nil || len(fields) == 0 {
		return nil, Lease{}, err
	}
	data := make(map[string]string, len(fields)/2)
	for i := 0; i < len(fields); i += 2 {
		data[fields[i]] = fields[i+1]
	}
	hash := redis.NewMapStringStringCmd(ctx)
	hash.SetVal(data)
	var t Task
	if err := hash.Scan(&t); err != nil {
		return nil, Lease{}, err
	}
	return &t, Lease{t.ID, t.WorkerID, t.Token, t.Attempt, time.UnixMilli(t.LeaseUntilMS)}, nil
}

func (q *Queue) Renew(ctx context.Context, l Lease, ttl time.Duration) (bool, error) {
	if ttl < time.Millisecond {
		return false, ErrInvalid
	}
	n, err := q.run(ctx, renew, nil, l.TaskID, l.WorkerID, l.Token, ttl.Milliseconds()).Int()
	return n == 1, err
}

func (q *Queue) Ack(ctx context.Context, l Lease) (bool, error) {
	n, err := q.run(ctx, ack, nil, l.TaskID, l.WorkerID, l.Token, q.retention.Milliseconds()).Int()
	return n == 1, err
}

// Defer relinquishes a fenced lease without spending a retry.
func (q *Queue) Defer(ctx context.Context, l Lease, reason string, delay time.Duration) (string, error) {
	return q.run(ctx, deferTask, nil, l.TaskID, l.WorkerID, l.Token, reason, delayMS(delay)).Text()
}

func (q *Queue) Nack(ctx context.Context, l Lease, message string, retryable bool, delay time.Duration) (string, error) {
	return q.NackFailure(ctx, l, Failure{Message: message, Retryable: retryable}, delay)
}

type Failure struct {
	Message, Code, Upstream string
	StatusCode              int
	Retryable               bool
}

func (q *Queue) NackFailure(ctx context.Context, l Lease, f Failure, delay time.Duration) (string, error) {
	return q.run(ctx, nack, nil, l.TaskID, l.WorkerID, l.Token, f.Message, f.Retryable, delayMS(delay), f.Code, f.StatusCode, f.Upstream).Text()
}

func (q *Queue) Reclaim(ctx context.Context, limit int, delay time.Duration) ([]string, error) {
	if limit <= 0 {
		return nil, ErrInvalid
	}
	return q.run(ctx, reclaim, nil, "", limit, delayMS(delay)).StringSlice()
}

func (q *Queue) InspectTask(ctx context.Context, id string) (Task, error) {
	cmd := q.db.HGetAll(ctx, q.prefix+"task:"+id)
	if err := cmd.Err(); err != nil {
		return Task{}, err
	}
	if len(cmd.Val()) == 0 {
		return Task{}, redis.Nil
	}
	var t Task
	err := cmd.Scan(&t)
	return t, err
}

func (q *Queue) DLQList(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, ErrInvalid
	}
	return q.db.LRange(ctx, q.prefix+"dlq", 0, int64(limit-1)).Result()
}

func (q *Queue) ReplayDLQ(ctx context.Context, id string) (bool, error) {
	n, err := q.run(ctx, enqueue, nil, id, "replay").Int()
	return n == 1, err
}

type Stats struct{ High, Default, Low, Delayed, Inflight, DLQ int64 }

func (q *Queue) Stats(ctx context.Context) (Stats, error) {
	p := q.db.TxPipeline()
	high := p.LLen(ctx, q.prefix+"ready:high")
	normal := p.LLen(ctx, q.prefix+"ready:default")
	low := p.LLen(ctx, q.prefix+"ready:low")
	delayed := p.ZCard(ctx, q.prefix+"delayed")
	in := p.ZCard(ctx, q.prefix+"inflight")
	dlq := p.LLen(ctx, q.prefix+"dlq")
	_, err := p.Exec(ctx)
	return Stats{high.Val(), normal.Val(), low.Val(), delayed.Val(), in.Val(), dlq.Val()}, err
}

// Backoff uses equal jitter in half to all of the capped exponential delay.
func Backoff(attempt int, base, maxDelay time.Duration) time.Duration {
	d := min(base, maxDelay)
	if d <= 0 {
		return 0
	}
	for i := 1; i < attempt && d < maxDelay; i++ {
		d += min(d, maxDelay-d)
	}
	return d - d/2 + rand.N(d/2+1)
}
