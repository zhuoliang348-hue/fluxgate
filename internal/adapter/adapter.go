// Package adapter defines the provider contract. JSON values preserve vendor
// extensions (tool calls, multimodal content, token details) without float conversion.
package adapter

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"net"
	"net/http"
)

type ChatMessage struct {
	Role    string         `json:"role"`
	Content jsontext.Value `json:"content,omitzero"`
	Extra   jsontext.Value `json:",embed"`
}

type ChatRequest struct {
	Model         string         `json:"model"`
	Messages      []ChatMessage  `json:"messages"`
	Stream        bool           `json:"stream"`
	StreamOptions jsontext.Value `json:"stream_options,omitzero"`
	Temperature   *float64       `json:"temperature,omitzero"`
	MaxTokens     *int           `json:"max_tokens,omitzero"`
	Extra         jsontext.Value `json:",embed"`
	Headers       http.Header    `json:"-"`
}

type Usage struct {
	PromptTokens     int            `json:"prompt_tokens"`
	CompletionTokens int            `json:"completion_tokens"`
	TotalTokens      int            `json:"total_tokens"`
	Extra            jsontext.Value `json:",embed"`
}

type ChatResponse struct {
	ID      string           `json:"id,omitzero"`
	Object  string           `json:"object,omitzero"`
	Model   string           `json:"model,omitzero"`
	Created int64            `json:"created,omitzero"`
	Choices []jsontext.Value `json:"choices"`
	Usage   *Usage           `json:"usage,omitzero"`
	Extra   jsontext.Value   `json:",embed"`
}

type StreamChunk ChatResponse

type ProviderError struct {
	StatusCode int    `json:"-"`
	Type       string `json:"type"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	Retryable  bool   `json:"retryable"`
}

func (e *ProviderError) Error() string { return e.Message }

func NewError(status int, typ, code, message string) *ProviderError {
	return &ProviderError{StatusCode: status, Type: typ, Code: code, Message: message,
		Retryable: status == 429 || (status >= 500 && status <= 599)}
}

// AsProviderError keeps transport details (including private endpoints) off the wire.
func AsProviderError(err error) *ProviderError {
	var pe *ProviderError
	if errors.As(err, &pe) {
		return pe
	}
	var ne net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return NewError(499, "request_error", "canceled", "Request canceled")
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()):
		return NewError(504, "server_error", "upstream_timeout", "Upstream timed out")
	default:
		return NewError(502, "server_error", "upstream_error", "Invalid or incomplete upstream response")
	}
}

type Provider interface {
	ChatCompletion(context.Context, *ChatRequest) (*ChatResponse, error)
	ChatCompletionStream(context.Context, *ChatRequest) (StreamReader, error)
}

// StreamReader has one consumer. Close is idempotent and must interrupt a blocked Recv.
// Only a complete [DONE] frame maps to io.EOF.
type StreamReader interface {
	Recv(context.Context) (*StreamChunk, error)
	Close() error
}
