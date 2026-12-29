// Package openai adapts the OpenAI chat completions HTTP and SSE APIs.
package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/config"
	"go.opentelemetry.io/otel/propagation"
)

type Client struct {
	upstream         config.UpstreamConfig
	http             *http.Client
	endpoint         string
	timeout          time.Duration
	allowMockHeaders bool
	unpooled         bool
}

var _ adapter.Provider = (*Client)(nil)

func New(u config.UpstreamConfig, t config.TransportConfig) *Client {
	return NewWithProxy(u, t, config.ProxyConfig{})
}

func NewWithProxy(u config.UpstreamConfig, t config.TransportConfig, p config.ProxyConfig) *Client {
	return NewWithOptions(u, t, p, Options{})
}

// Options permits an injected RoundTripper and an opt-out from pooled SSE buffers.
type Options struct {
	Transport          http.RoundTripper
	DisableBufferReuse bool
}

func NewWithOptions(u config.UpstreamConfig, t config.TransportConfig, p config.ProxyConfig, opts Options) *Client {
	transport := opts.Transport
	if transport == nil {
		dialer := net.Dialer{Timeout: t.DialTimeout, KeepAlive: 30 * time.Second}
		transport = &http.Transport{
			Proxy: http.ProxyFromEnvironment, DialContext: dialer.DialContext,
			ForceAttemptHTTP2: true, MaxIdleConns: t.MaxIdleConns, MaxIdleConnsPerHost: t.MaxIdleConnsPerHost,
			IdleConnTimeout: t.IdleConnTimeout, ResponseHeaderTimeout: t.ResponseHeaderTimeout,
			TLSHandshakeTimeout: t.DialTimeout,
		}
	}
	return &Client{upstream: u, timeout: u.Timeout, unpooled: opts.DisableBufferReuse,
		allowMockHeaders: p.AllowMockHeaders == nil || *p.AllowMockHeaders,
		http:             &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		endpoint:         strings.TrimRight(u.BaseURL, "/") + "/chat/completions",
	}
}

func (c *Client) CloseIdleConnections() { c.http.CloseIdleConnections() }

func (c *Client) send(ctx context.Context, req *adapter.ChatRequest, stream bool) (io.ReadCloser, error) {
	body := *req
	body.Stream = stream
	body.Model = c.upstream.UpstreamModel(req.Model)
	payload, err := json.Marshal(&body)
	if err != nil {
		return nil, adapter.NewError(400, "invalid_request_error", "invalid_body", "Invalid request body")
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, adapter.AsProviderError(err)
	}
	r.Header.Set("Content-Type", "application/json")
	if stream {
		r.Header.Set("Accept", "text/event-stream")
	}
	if c.upstream.APIKey != "" {
		r.Header.Set("Authorization", "Bearer "+c.upstream.APIKey)
	}
	if id := req.Headers.Get("X-Request-ID"); id != "" {
		r.Header.Set("X-Request-ID", id)
	}
	if c.allowMockHeaders {
		for key, values := range req.Headers {
			if strings.HasPrefix(strings.ToLower(key), "x-mock-") {
				for _, v := range values {
					r.Header.Add(key, v)
				}
			}
		}
	}
	for k, v := range c.upstream.ExtraHeaders {
		r.Header.Set(k, v)
	}
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(r.Header))
	resp, err := c.http.Do(r)
	if err != nil {
		return nil, adapter.AsProviderError(err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, decodeError(resp.StatusCode, resp.Body)
	}
	return resp.Body, nil
}

func decodeError(status int, r io.Reader) *adapter.ProviderError {
	if status < 400 || status > 599 {
		return adapter.AsProviderError(errors.New("unexpected response status"))
	}
	typ := "invalid_request_error"
	if status == 429 {
		typ = "rate_limit_error"
	} else if status >= 500 {
		typ = "server_error"
	}
	e := adapter.NewError(status, typ, strconv.Itoa(status), http.StatusText(status))
	var envelope struct {
		Error struct {
			Type    string         `json:"type"`
			Message string         `json:"message"`
			Code    jsontext.Value `json:"code"`
		} `json:"error"`
	}
	if json.UnmarshalRead(io.LimitReader(r, 64<<10), &envelope) == nil {
		detail := envelope.Error
		if detail.Type != "" {
			e.Type = detail.Type
		}
		if detail.Message != "" {
			e.Message = detail.Message
		}
		switch detail.Code.Kind() {
		case '"':
			_ = json.Unmarshal(detail.Code, &e.Code)
		case '0':
			e.Code = string(detail.Code)
		}
	}
	return e
}

func (c *Client) ChatCompletion(ctx context.Context, req *adapter.ChatRequest) (*adapter.ChatResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	body, err := c.send(ctx, req, false)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	const maxResponse = 16 << 20
	limited := &io.LimitedReader{R: body, N: maxResponse + 1}
	var resp *adapter.ChatResponse
	if err := json.UnmarshalRead(limited, &resp); err != nil {
		return nil, adapter.AsProviderError(err)
	}
	if limited.N == 0 || resp == nil || resp.Choices == nil {
		return nil, adapter.AsProviderError(io.ErrUnexpectedEOF)
	}
	return resp, nil
}

func (c *Client) ChatCompletionStream(ctx context.Context, req *adapter.ChatRequest) (adapter.StreamReader, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	body, err := c.send(ctx, req, true)
	if err != nil {
		cancel()
		return nil, err
	}
	var reader *bufio.Reader
	if c.unpooled {
		reader = bufio.NewReaderSize(body, readerSize)
	} else {
		reader = readers.Get().(*bufio.Reader)
		reader.Reset(body)
	}
	s := &streamReader{ctx: ctx, cancel: cancel, body: body, reader: reader, unpooled: c.unpooled}
	s.stop = context.AfterFunc(ctx, s.release)
	return s, nil
}
