package conformance

import (
	"errors"
	"io"
	"sync"

	"github.com/djylb/compress"
)

// pipeStream is one end of an in-memory Stream pair: synchronous writes
// (io.Pipe), FIN by CloseWrite, Cancel resets both directions of both ends
// and records the cause.
type pipeStream struct {
	r     *io.PipeReader
	w     *io.PipeWriter
	peer  *pipeStream
	cause error
	mu    sync.Mutex
}

var errReset = errors.New("pipe stream reset")

// pipePair returns two connected streams.
func pipePair() (*pipeStream, *pipeStream) {
	ar, bw := io.Pipe()
	br, aw := io.Pipe()
	a := &pipeStream{r: ar, w: aw}
	b := &pipeStream{r: br, w: bw}
	a.peer, b.peer = b, a
	return a, b
}

func (s *pipeStream) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s *pipeStream) Write(p []byte) (int, error) { return s.w.Write(p) }

// Close ends both directions of this end.
func (s *pipeStream) Close() error {
	_ = s.w.Close()
	return s.r.Close()
}

// CloseWrite sends FIN.
func (s *pipeStream) CloseWrite() error { return s.w.Close() }

// Cancel resets both ends. Both causes are recorded before either pipe
// closes: a reader woken by the reset must already see Cause.
func (s *pipeStream) Cancel(cause error) {
	ends := []*pipeStream{s, s.peer}
	for _, e := range ends {
		e.mu.Lock()
		if e.cause == nil {
			e.cause = cause
		}
		e.mu.Unlock()
	}
	for _, e := range ends {
		_ = e.w.CloseWithError(errReset)
		_ = e.r.CloseWithError(errReset)
	}
}

// Cause is the cause of the first Cancel seen by this end, nil if none.
func (s *pipeStream) Cause() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cause
}

var _ compress.Stream = (*pipeStream)(nil)
