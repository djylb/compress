package compress

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"
)

// errCancelled is the cause the tests cancel with.
var errCancelled = errors.New("test: cancelled")

// testCodecs returns the codec state of the tests: the fake engines, zstd
// first.
func testCodecs(tb testing.TB, low bool, algs ...Algorithm) (*Codecs, *fakeZstd) {
	tb.Helper()
	z := &fakeZstd{}
	if len(algs) == 0 {
		algs = []Algorithm{NewZstd(z), NewSnappy(fakeSnappy{})}
	}
	x, err := NewCodecs(low, algs...)
	if err != nil {
		tb.Fatal(err)
	}
	return x, z
}

// tc is the shared codec state of the tests.
var tc = func() *Codecs {
	x, err := NewCodecs(false, NewZstd(&fakeZstd{}), NewSnappy(fakeSnappy{}))
	if err != nil {
		panic(err)
	}
	return x
}()

func mustWrap(tb testing.TB, x *Codecs, s Stream, alg Alg, prefix []byte, l Limits) Stream {
	tb.Helper()
	c, err := x.Wrap(s, alg, prefix, l)
	if err != nil {
		tb.Fatal(err)
	}
	return c
}

func pair(tb testing.TB, alg Alg) (Stream, Stream, *pipeStream) {
	tb.Helper()
	a, b := pipePair()
	return mustWrap(tb, tc, a, alg, nil, Limits{}), mustWrap(tb, tc, b, alg, nil, Limits{}), a
}

// payload is half repetitive text, half random bytes.
func payload(n int) []byte {
	r := rand.New(rand.NewPCG(1, 2))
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

// runs is n bytes both fake engines compress: one repeated byte.
func runs(n int) []byte { return bytes.Repeat([]byte{'a'}, n) }

// random is n incompressible bytes.
func random(n int) []byte {
	r := rand.New(rand.NewPCG(3, 4))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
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
func transfer(t *testing.T, a, b Stream, p []byte) {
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

type ends struct{ a, b Stream }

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

// spawnGo runs Sweep's frame ends on their own goroutines.
func spawnGo(f func()) { go f() }

// idleOut runs three sweeps (two whole generations without writes) and
// waits for the frames to end.
func idleOut(t *testing.T, x *Codecs) {
	t.Helper()
	x.Sweep(spawnGo, Limits{})
	x.Sweep(spawnGo, Limits{})
	x.Sweep(spawnGo, Limits{})
	waitFor(t, "idle frames to end", func() bool { s := x.Stats(); return s.Open == 0 && s.Encoders == 0 })
}

// compressedOn returns what a stream of x writes for p: ended with
// CloseWrite, or (end false) cut where it stands.
func compressedOn(t *testing.T, x *Codecs, alg Alg, p []byte, end bool, l Limits) []byte {
	t.Helper()
	a, b := pipePair()
	ca := mustWrap(t, x, a, alg, nil, l)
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

func compressed(t *testing.T, alg Alg, p []byte, end bool) []byte {
	t.Helper()
	return compressedOn(t, tc, alg, p, end, Limits{})
}

// decode feeds raw to a wrapped stream (half of it as the prefix) and
// reads it all.
func decode(t *testing.T, alg Alg, raw []byte, l Limits) ([]byte, *pipeStream, error) {
	t.Helper()
	a, b := pipePair()
	cb := mustWrap(t, tc, b, alg, raw[:len(raw)/2], l)
	go func() {
		_, _ = a.Write(raw[len(raw)/2:])
		_ = a.CloseWrite()
	}()
	got, err := io.ReadAll(cb)
	return got, a, err
}
