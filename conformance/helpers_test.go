package conformance

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"
	mrand "math/rand/v2"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/compress"
	snappyeng "github.com/djylb/compress/snappy"
	zstdeng "github.com/djylb/compress/zstd"
	"github.com/klauspost/compress/s2"
	kz "github.com/klauspost/compress/zstd"
)

// errCancelled is the cause the tests cancel with.
var errCancelled = errors.New("test: cancelled")

// judgeBytes is the part of a direction the adaptive skip judges: the
// first 64 KiB sent through the encoder.
const judgeBytes = 64 << 10

// snappyBlock is the largest chunk of the snappy framing format.
const snappyBlock = 64 << 10

func newCodecs(t *testing.T) *compress.Codecs {
	t.Helper()
	x, err := compress.NewCodecs(false, zstdeng.Algorithm(), snappyeng.Algorithm())
	if err != nil {
		t.Fatal(err)
	}
	return x
}

// counting counts the codecs the pools ask the engines for.
type counting struct {
	zstdeng.Engine
	made atomic.Int64
}

func (c *counting) NewEncoder(w uint64) (compress.ZstdEncoder, error) {
	c.made.Add(1)
	return c.Engine.NewEncoder(w)
}

func (c *counting) NewDecoder(w uint64) (compress.ZstdDecoder, error) {
	c.made.Add(1)
	return c.Engine.NewDecoder(w)
}

// newCounting is newCodecs with the zstd engine counted.
func newCounting(t *testing.T) (*compress.Codecs, *counting) {
	t.Helper()
	c := &counting{}
	x, err := compress.NewCodecs(false, compress.NewZstd(c), snappyeng.Algorithm())
	if err != nil {
		t.Fatal(err)
	}
	return x, c
}

func wrap(t *testing.T, x *compress.Codecs, s compress.Stream, alg compress.Alg, prefix []byte, l compress.Limits) compress.Stream {
	t.Helper()
	c, err := x.Wrap(s, alg, prefix, l)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// tc is the shared codec state of the tests.
var tc = func() *compress.Codecs {
	x, err := compress.NewCodecs(false, zstdeng.Algorithm(), snappyeng.Algorithm())
	if err != nil {
		panic(err)
	}
	return x
}()

func pair(t *testing.T, alg compress.Alg, l compress.Limits) (compress.Stream, compress.Stream) {
	t.Helper()
	a, b := pipePair()
	return wrap(t, tc, a, alg, nil, l), wrap(t, tc, b, alg, nil, l)
}

// payload is half compressible text, half random bytes.
func payload(n int) []byte {
	r := mrand.New(mrand.NewPCG(1, 2))
	b := make([]byte, n)
	for i := range b {
		if i/4096%2 == 0 {
			b[i] = "the quick brown fox "[i%20]
		} else {
			b[i] = byte(r.Uint32())
		}
	}
	return b
}

func randBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

func heapNow() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// transfer writes p on a and reads it on b.
func transfer(t *testing.T, a, b compress.Stream, p []byte) {
	t.Helper()
	errc := make(chan error, 1)
	go func() { _, err := a.Write(p); errc <- err }()
	got := make([]byte, len(p))
	if _, err := io.ReadFull(b, got); err != nil || !bytes.Equal(got, p) {
		t.Fatalf("transfer: %v", err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

type ends struct{ a, b compress.Stream }

func cancelAll(es []ends) {
	for _, e := range es {
		e.a.Cancel(errCancelled)
		e.b.Cancel(errCancelled)
	}
}

// waitFor polls cond for up to 5 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for range 500 {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// compressedOn returns what a stream of x writes for p, ended with
// CloseWrite or (end false) cut where it stands.
func compressedOn(t *testing.T, x *compress.Codecs, alg compress.Alg, p []byte, end bool, l compress.Limits) []byte {
	t.Helper()
	a, b := pipePair()
	ca := wrap(t, x, a, alg, nil, l)
	out := make(chan []byte)
	go func() { r, _ := io.ReadAll(b); out <- r }()
	if len(p) > 0 {
		if _, err := ca.Write(p); err != nil {
			t.Fatal(err)
		}
	}
	if end {
		_ = ca.CloseWrite()
	} else {
		_ = a.CloseWrite()
	}
	r := <-out
	ca.Cancel(errCancelled) // an unended encoder is returned
	return r
}

func compressed(t *testing.T, alg compress.Alg, p []byte, end bool) []byte {
	t.Helper()
	return compressedOn(t, tc, alg, p, end, compress.Limits{})
}

// decode feeds raw to a wrapped stream (half of it as the prefix) and
// reads it all.
func decode(t *testing.T, alg compress.Alg, raw []byte, l compress.Limits) ([]byte, *pipeStream, error) {
	t.Helper()
	a, b := pipePair()
	cb := wrap(t, tc, b, alg, raw[:len(raw)/2], l)
	go func() {
		_, _ = a.Write(raw[len(raw)/2:])
		_ = a.CloseWrite()
	}()
	got, err := io.ReadAll(cb)
	return got, a, err
}

// plainDecode decodes with the libraries directly (interop).
func plainDecode(t *testing.T, alg compress.Alg, raw []byte) []byte {
	t.Helper()
	var r io.Reader
	if alg == compress.Zstd {
		d, err := kz.NewReader(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		r = d
	} else {
		r = s2.NewReader(bytes.NewReader(raw))
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("alg %v: %v", alg, err)
	}
	return got
}
