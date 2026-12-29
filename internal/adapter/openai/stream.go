package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"sync"

	"github.com/fluxgate/fluxgate/internal/adapter"
)

const readerSize = 8 << 10

var readers = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, readerSize) }}

type streamReader struct {
	unpooled bool
	ctx      context.Context
	cancel   context.CancelFunc
	stop     func() bool
	body     io.ReadCloser
	once     sync.Once
	closeErr error
	mu       sync.Mutex // protects the pooled reader, never needed to interrupt the socket
	reader   *bufio.Reader
}

func (s *streamReader) release() {
	s.once.Do(func() {
		s.cancel()
		s.closeErr = s.body.Close()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.reader.Reset(nil)
		if !s.unpooled {
			readers.Put(s.reader)
		}
		s.reader = nil
	})
}

func (s *streamReader) Close() error {
	s.stop()
	s.release()
	return s.closeErr
}

func (s *streamReader) terminalError() error {
	err := s.ctx.Err()
	if err == context.DeadlineExceeded {
		return adapter.AsProviderError(err)
	}
	return err
}

func (s *streamReader) Recv(ctx context.Context) (chunk *adapter.StreamChunk, err error) {
	// A caller may provide a shorter per-read deadline than the stream lifetime.
	stop := context.AfterFunc(ctx, s.release)
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		stop()
		if err != nil {
			_ = s.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.reader == nil {
		return nil, s.terminalError()
	}
	for {
		line, err := readLine(s.reader)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err := s.terminalError(); err != nil {
			return nil, err
		}
		if err != nil {
			return nil, adapter.AsProviderError(err)
		}
		data, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok {
			continue
		} // comments, blank lines and event metadata
		data = bytes.TrimSpace(data)
		if bytes.Equal(data, []byte("[DONE]")) {
			return nil, io.EOF
		}
		if err := json.Unmarshal(data, &chunk); err == nil && chunk != nil {
			if len(chunk.Extra) > 0 {
				var envelope struct {
					Error jsontext.Value `json:"error"`
				}
				if json.Unmarshal(chunk.Extra, &envelope) == nil && envelope.Error.Kind() == '{' {
					return nil, decodeError(502, bytes.NewReader(data))
				}
			}
			if chunk.Choices != nil || chunk.Usage != nil {
				return chunk, nil
			}
		}

		return nil, adapter.NewError(502, "server_error", "invalid_chunk", "Invalid upstream SSE chunk")
	}
}

// The fast path borrows the reader's buffer until the next read. Only long
// lines allocate extra space, and that space is never retained in the pool.
func readLine(r *bufio.Reader) ([]byte, error) {
	const maxLine = 8 << 20
	var line []byte
	for {
		part, err := r.ReadSlice('\n')
		if len(line)+len(part) > maxLine {
			return nil, errors.New("SSE line exceeds 8 MiB")
		}
		if err == nil && line == nil {
			return part, nil
		}
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		if err != nil && err != bufio.ErrBufferFull {
			return nil, err
		}
		line = append(line, part...)
		if err == nil {
			return line, nil
		}
	}
}
