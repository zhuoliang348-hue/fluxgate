package batch

import (
	"context"
	"slices"
	"strings"
	"sync"
)

type MemStore struct {
	stateMachine
	mu      sync.Mutex
	batches map[string]Batch
	items   map[string][]Item
	idem    map[[2]string]string
}

func NewMemStore() *MemStore {
	s := &MemStore{batches: make(map[string]Batch), items: make(map[string][]Item), idem: make(map[[2]string]string)}
	s.backend = s
	return s
}

func (s *MemStore) CountActiveItems(ctx context.Context, tenantID string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active(tenantID), ctx.Err()
}

func (s *MemStore) active(tenantID string) int64 {
	var n int64
	for _, b := range s.batches {
		if b.TenantID == tenantID && (b.Status == Queued || b.Status == InProgress) {
			n += int64(b.Total - b.Completed - b.Failed - b.Canceled)
		}
	}
	return n
}

func (s *MemStore) insert(ctx context.Context, b Batch, items []Item) (Batch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	key := [2]string{b.TenantID, b.IdempotencyKey}
	if id := s.idem[key]; id != "" {
		return s.batches[id], nil
	}
	if old, ok := s.batches[b.ID]; ok {
		return old, nil
	}
	if b.ActiveLimit > 0 && s.active(b.TenantID)+int64(b.Total) > int64(b.ActiveLimit) {
		return Batch{}, ErrBacklog
	}
	b.ActiveLimit = 0
	if b.IdempotencyKey != "" {
		s.idem[key] = b.ID
	}
	s.batches[b.ID], s.items[b.ID] = b, items
	return b, nil
}

func (s *MemStore) Get(ctx context.Context, id string) (Batch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.batches[id]
	if !ok {
		return Batch{}, ErrNotFound
	}
	return b, ctx.Err()
}

func (i Item) clone() Item {
	i.Request = i.Request.Clone()
	i.Response = i.Response.Clone()
	return i
}

func (s *MemStore) Results(ctx context.Context, id string) ([]Item, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.items[id] == nil {
		return nil, ErrNotFound
	}
	items := slices.Clone(s.items[id])
	for n := range items {
		items[n] = items[n].clone()
	}
	return items, ctx.Err()
}

func (s *MemStore) Item(ctx context.Context, id string, index int) (Item, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < 0 || index >= len(s.items[id]) {
		return Item{}, ErrNotFound
	}
	return s.items[id][index].clone(), ctx.Err()
}

func (s *MemStore) update(ctx context.Context, id string, index int, fn edit) (Batch, Item, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Batch{}, Item{}, err
	}
	b, ok := s.batches[id]
	items := s.items[id]
	if !ok || index >= len(items) {
		return Batch{}, Item{}, ErrNotFound
	}
	var i Item
	if index >= 0 {
		i = items[index]
	}
	if err := fn(&b, &i); err != nil {
		return Batch{}, Item{}, err
	}
	if index >= 0 {
		items[index] = i
	}
	if b.Status == Canceled && s.batches[id].Status != Canceled {
		for n := range items {
			v := &items[n]
			if !v.Terminal() {
				v.BillingPending = b.KeyID != "" && v.Status == Running
				v.Status, v.UpdatedAt = Canceled, b.CompletedAt
			}
		}
	}
	s.batches[id] = b
	return b, i.clone(), nil
}

func (s *MemStore) Pending(ctx context.Context, after string, limit int) ([]Ref, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var refs []Ref
	for _, items := range s.items {
		for _, v := range items {
			if v.RequestID > after && (!v.Terminal() || v.BillingPending) {
				refs = append(refs, Ref{v.BatchID, v.RequestID, v.TaskID, v.Index, v.BillingPending})
			}
		}
	}
	slices.SortFunc(refs, func(a, b Ref) int { return strings.Compare(a.RequestID, b.RequestID) })
	return refs[:min(len(refs), max(0, limit))], ctx.Err()
}
