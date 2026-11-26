// Package teststream supplies shared in-memory transports for codec tests.
package teststream

import (
	"errors"
	"io"
	"sync"
)

// Pipe is one end of an in-memory Stream pair: synchronous writes
// (io.Pipe), FIN by CloseWrite, Cancel resets both directions of both ends
// and records the cause.
type Pipe struct {
	r     *io.PipeReader
	w     *io.PipeWriter
	peer  *Pipe
	cause error
	mu    sync.Mutex
}

var errReset = errors.New("pipe stream reset")

// Pair returns two connected streams.
func Pair() (*Pipe, *Pipe) {
	ar, bw := io.Pipe()
	br, aw := io.Pipe()
	a := &Pipe{r: ar, w: aw}
	b := &Pipe{r: br, w: bw}
	a.peer, b.peer = b, a
	return a, b
}

func (s *Pipe) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s *Pipe) Write(p []byte) (int, error) { return s.w.Write(p) }

// Close ends both directions of this end.
func (s *Pipe) Close() error {
	_ = s.w.Close()
	return s.r.Close()
}

// CloseWrite sends FIN.
func (s *Pipe) CloseWrite() error { return s.w.Close() }

// Cancel resets both ends. Both causes are recorded before either pipe
// closes: a reader woken by the reset must already see Cause.
func (s *Pipe) Cancel(cause error) {
	ends := []*Pipe{s, s.peer}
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
func (s *Pipe) Cause() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cause
}
