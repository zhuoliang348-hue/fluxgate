// Package batch owns durable batch progress and immutable per-item results.
package batch

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/fluxgate/fluxgate/internal/queue"
)

const (
	Queued     = "queued"
	Running    = "running"
	InProgress = "in_progress"
	Completed  = "completed"
	Failed     = "failed"
	Canceled   = "canceled"
)

var (
	ErrNotFound = errors.New("batch or item not found")
	ErrInvalid  = errors.New("invalid batch or transition")
	ErrBacklog  = errors.New("batch backlog exceeded")
	ErrStale    = errors.New("stale batch lease")
)

type Batch struct {
	ActiveLimit    int       `json:"-"` // admission only; never persisted
	ID             string    `json:"batch_id"`
	IdempotencyKey string    `json:"-"`
	TenantID       string    `json:"-"`
	KeyID          string    `json:"-"`
	Status         string    `json:"status"`
	Priority       string    `json:"priority"`
	MaxRetries     int       `json:"max_retries"`
	Total          int       `json:"total_items"`
	Completed      int       `json:"completed_items"`
	Failed         int       `json:"failed_items"`
	Canceled       int       `json:"canceled_items"`
	WebhookURL     string    `json:"-"`
	WebhookStatus  string    `json:"webhook_status"`
	CreatedAt      time.Time `json:"created_at"`
	CompletedAt    time.Time `json:"completed_at,omitzero"`
}

type Item struct {
	BatchID        string         `json:"-"`
	Index          int            `json:"item_index"`
	RequestID      string         `json:"request_id"`
	TaskID         string         `json:"-"`
	Model          string         `json:"model"`
	Request        jsontext.Value `json:"-"`
	Attempts       int            `json:"attempts"`
	UpdatedAt      time.Time      `json:"updated_at"`
	Token          int64          `json:"-"`
	BillingPending bool           `json:"-"`
	Result
}

type Result struct {
	Status       string         `json:"status"`
	Response     jsontext.Value `json:"response,omitzero"`
	ErrorCode    string         `json:"error_code,omitzero"`
	ErrorMessage string         `json:"error_message,omitzero"`
	CostMicros   int64          `json:"cost_micros"`
	Upstream     string         `json:"-"`
	StatusCode   int            `json:"-"`
}

func (i Item) Terminal() bool {
	return i.Status == Completed || i.Status == Failed || i.Status == Canceled
}

func RequestID(id string, index int) string { return fmt.Sprintf("batch:%s:item:%d", id, index) }

// Ref is sufficient to repair a missed enqueue, a dead task or a pending charge.
type Ref struct {
	BatchID, RequestID, TaskID string
	Index                      int
	BillingPending             bool
}

type Store interface {
	CountActiveItems(ctx context.Context, tenantID string) (int64, error)
	Create(context.Context, Batch, []Item) (Batch, error)
	Get(ctx context.Context, id string) (Batch, error)
	Results(ctx context.Context, id string) ([]Item, error)
	Item(ctx context.Context, id string, index int) (Item, error)
	Start(ctx context.Context, id string, index, attempt int, token int64) (Batch, Item, error)
	Finish(ctx context.Context, id string, index int, token int64, result Result) (Batch, bool, error)
	Cancel(ctx context.Context, id string) (Batch, bool, error)
	SetWebhook(ctx context.Context, id, status string) error
	Billed(ctx context.Context, id string, index int, cost int64) error
	Pending(ctx context.Context, after string, limit int) ([]Ref, error)
}

// Both implementations serialize edits on the parent first. A negative index
// reserves a batch-only edit, including bulk cancellation.
type edit func(*Batch, *Item) error
type backend interface {
	insert(context.Context, Batch, []Item) (Batch, error)
	update(context.Context, string, int, edit) (Batch, Item, error)
}

type stateMachine struct{ backend }

func (s stateMachine) Create(ctx context.Context, in Batch, input []Item) (Batch, error) {
	if len(input) == 0 || !queue.ValidPriority(in.Priority) || in.MaxRetries < 1 || in.MaxRetries > math.MaxInt32 {
		return Batch{}, ErrInvalid
	}
	b := Batch{ActiveLimit: in.ActiveLimit, ID: in.ID, TenantID: in.TenantID, KeyID: in.KeyID, IdempotencyKey: in.IdempotencyKey, Priority: in.Priority,
		MaxRetries: in.MaxRetries, Total: len(input), Status: Queued, WebhookURL: in.WebhookURL, CreatedAt: time.Now().UTC()}
	if b.ID == "" {
		b.ID = rand.Text()
	}
	if b.WebhookURL != "" {
		b.WebhookStatus = "pending"
	}
	items := make([]Item, len(input))
	for n, v := range input {
		if v.Model == "" || !v.Request.IsValid() {
			return Batch{}, ErrInvalid
		}
		id := RequestID(b.ID, n)
		taskID := v.TaskID
		if taskID == "" {
			taskID = id
		}
		items[n] = Item{BatchID: b.ID, Index: n, RequestID: id, TaskID: taskID, Model: v.Model, Request: v.Request.Clone(), Result: Result{Status: Queued}, UpdatedAt: b.CreatedAt}
	}
	saved, err := s.insert(ctx, b, items)
	if err == nil && saved.TenantID != b.TenantID {
		return Batch{}, ErrInvalid
	}
	return saved, err
}

func (s stateMachine) Start(ctx context.Context, id string, index, attempt int, token int64) (Batch, Item, error) {
	if index < 0 || attempt <= 0 || token <= 0 {
		return Batch{}, Item{}, ErrInvalid
	}
	return s.update(ctx, id, index, func(b *Batch, i *Item) error {
		if i.Terminal() {
			return nil
		}
		if token < i.Token {
			return ErrStale
		}
		b.Status = InProgress
		i.Token, i.Attempts, i.Status, i.UpdatedAt = token, attempt, Running, time.Now().UTC()
		return nil
	})
}

func (b *Batch) finish(now time.Time) bool {
	if b.Completed+b.Failed+b.Canceled != b.Total || !b.CompletedAt.IsZero() {
		return false
	}
	b.CompletedAt = now
	switch {
	case b.Canceled > 0:
		b.Status = Canceled
	case b.Completed > 0:
		b.Status = Completed
	default:
		b.Status = Failed
	}
	return true
}

func (s stateMachine) Finish(ctx context.Context, id string, index int, token int64, r Result) (Batch, bool, error) {
	if index < 0 || token <= 0 || (r.Status != Completed && r.Status != Failed) || r.CostMicros < 0 {
		return Batch{}, false, ErrInvalid
	}
	var justFinished bool
	b, _, err := s.update(ctx, id, index, func(b *Batch, i *Item) error {
		if i.Terminal() {
			return nil
		}
		if i.Token > token || r.Status == Completed && i.Token != token {
			return ErrStale
		}
		r.Response = r.Response.Clone()
		i.Result, i.Token, i.UpdatedAt, i.BillingPending = r, token, time.Now().UTC(), b.KeyID != ""
		if r.Status == Completed {
			b.Completed++
		} else {
			b.Failed++
		}
		justFinished = b.finish(i.UpdatedAt)
		return nil
	})
	return b, justFinished && err == nil, err
}

func (s stateMachine) Cancel(ctx context.Context, id string) (Batch, bool, error) {
	var done bool
	b, _, err := s.update(ctx, id, -1, func(b *Batch, _ *Item) error {
		if b.CompletedAt.IsZero() {
			b.Canceled = b.Total - b.Completed - b.Failed
			done = b.finish(time.Now().UTC())
		}
		return nil
	})
	return b, done && err == nil, err
}

func (s stateMachine) SetWebhook(ctx context.Context, id, status string) error {
	_, _, err := s.update(ctx, id, -1, func(b *Batch, _ *Item) error { b.WebhookStatus = status; return nil })
	return err
}

// Billed records the collectible amount from the idempotent ledger receipt.
func (s stateMachine) Billed(ctx context.Context, id string, index int, cost int64) error {
	if index < 0 || cost < 0 {
		return ErrInvalid
	}
	_, _, err := s.update(ctx, id, index, func(_ *Batch, i *Item) error {
		if i.BillingPending {
			i.BillingPending = false
			i.CostMicros = cost
		}
		return nil
	})
	return err
}
