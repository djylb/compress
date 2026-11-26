package teststream

import (
	"bytes"
	"crypto/sha3"
	"errors"
	"io"
	"runtime"
	"testing"
	"time"
)

// Payload interleaves text with reproducible high-entropy blocks.
func Payload(n int) []byte {
	b := Random(n)
	for i := range b {
		if i/4096%2 == 0 {
			b[i] = "the quick brown fox "[i%20]
		}
	}
	return b
}

// Random produces the same high-entropy prefix for each call.
func Random(n int) []byte {
	return sha3.SumSHAKE256([]byte("codec tests"), n)
}

// HeapNow samples retained heap after two garbage collections.
func HeapNow() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// Transfer checks delivery of a write over a duplex pair.
func Transfer(t *testing.T, a Direction, b io.Reader, p []byte) {
	t.Helper()
	if err := transfer(a, b, p); err != nil {
		t.Fatalf("transfer: %v", err)
	}
}

func transfer(a Direction, b io.Reader, p []byte) error {
	errc := make(chan error, 1)
	go func() {
		n, err := a.Write(p)
		if err == nil && n != len(p) {
			err = io.ErrShortWrite
		}
		if err != nil {
			a.Cancel(err)
		}
		errc <- err
	}()
	got := make([]byte, len(p))
	_, err := io.ReadFull(b, got)
	if err == nil && !bytes.Equal(got, p) {
		err = errors.New("received data differs")
	}
	if err != nil {
		a.Cancel(err)
	}
	return errors.Join(<-errc, err)
}

// WaitFor yields until the condition holds or its deadline expires.
func WaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if cond() {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("timed out waiting for %s", what)
}

// Direction is the transport contract exercised by the shared wire fixtures.
type Direction interface {
	io.ReadWriter
	CloseWrite() error
	Cancel(cause error)
}

// Encode captures one direction, optionally cutting it before the frame end.
func Encode(t *testing.T, wire, peer *Pipe, c Direction, p []byte, end bool) []byte {
	t.Helper()
	defer c.Cancel(io.ErrClosedPipe)
	out := make(chan []byte, 1)
	go func() { r, _ := io.ReadAll(peer); out <- r }()
	if len(p) > 0 {
		if _, err := c.Write(p); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	if end {
		err = c.CloseWrite()
	} else {
		err = wire.CloseWrite()
	}
	if err != nil {
		t.Fatal(err)
	}
	return <-out
}

// Decode supplies the remainder after the prefix used to wrap the peer.
func Decode(wire *Pipe, c io.Reader, remaining []byte) ([]byte, *Pipe, error) {
	go func() { _, _ = wire.Write(remaining); _ = wire.CloseWrite() }()
	got, err := io.ReadAll(c)
	return got, wire, err
}
