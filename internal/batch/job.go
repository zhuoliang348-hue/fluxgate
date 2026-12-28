package batch

import (
	"encoding/json/v2"

	"github.com/fluxgate/fluxgate/internal/queue"
)

// Job references the immutable request in the store. Redis holds no credentials.
type Job struct {
	BatchID string `json:"batch_id"`
	Index   int    `json:"item_index"`
}

func (b Batch) Task(index int) queue.Task {
	body, _ := json.Marshal(Job{b.ID, index})
	return queue.Task{ID: RequestID(b.ID, index), Payload: string(body), Priority: b.Priority, MaxRetries: b.MaxRetries}
}
