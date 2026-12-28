package adapter

import (
	"context"
	"fmt"
	"io"
	"testing"
)

func TestErrorClassification(t *testing.T) {
	for _, code := range []int{400, 401, 403, 404, 429, 500, 502, 503, 504} {
		e := NewError(code, "error", "test", "message")
		if e.Retryable != (code == 429 || code >= 500) || AsProviderError(fmt.Errorf("wrapped: %w", e)) != e || e.Error() != "message" {
			t.Fatal(e)
		}
	}
	for cause, status := range map[error]int{context.DeadlineExceeded: 504, context.Canceled: 499, io.ErrUnexpectedEOF: 502} {
		if got := AsProviderError(cause); got.StatusCode != status || got.Retryable != (status >= 500) {
			t.Fatalf("got %+v", got)
		}
	}
}
