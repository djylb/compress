package compress

import (
	"bytes"
	"errors"
	"testing"

	"github.com/djylb/compress/internal/teststream"
)

// errCancelled is the cause the tests cancel with.
var errCancelled = errors.New("test: cancelled")

// testCodecs returns the codec state of the tests: the fake engines, zstd
// first.
func testCodecs(tb testing.TB, config Config, algs ...Algorithm) (*Codecs, *fakeZstd) {
	tb.Helper()
	z := &fakeZstd{}
	if len(algs) == 0 {
		algs = []Algorithm{NewZstd(z), NewSnappy(fakeSnappy{})}
	}
	x, err := NewCodecs(config, algs...)
	if err != nil {
		tb.Fatal(err)
	}
	return x, z
}

// tc is the shared codec state of the tests.
var tc = func() *Codecs {
	x, err := NewCodecs(Config{}, NewZstd(&fakeZstd{}), NewSnappy(fakeSnappy{}))
	if err != nil {
		panic(err)
	}
	return x
}()

func mustWrap(tb testing.TB, x *Codecs, s Stream, alg Alg, prefix []byte, l StreamLimits) Stream {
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
	return mustWrap(tb, tc, a, alg, nil, StreamLimits{}), mustWrap(tb, tc, b, alg, nil, StreamLimits{}), a
}

// payload is half repetitive text, half random bytes.
var payload = teststream.Payload

// runs is n bytes both fake engines compress: one repeated byte.
func runs(n int) []byte { return bytes.Repeat([]byte{'a'}, n) }

// random is n incompressible bytes.
var random = teststream.Random

// transfer writes p on a and reads it on b.
var transfer = teststream.Transfer

type ends struct{ a, b Stream }

func cancelAll(es []ends) {
	for _, e := range es {
		e.a.Cancel(errCancelled)
		e.b.Cancel(errCancelled)
	}
}

// waitFor polls cond for up to 5 s.
var waitFor = teststream.WaitFor

// spawnGo runs Sweep's frame ends on their own goroutines.
func spawnGo(f func()) { go f() }

// idleOut runs three sweeps (two whole generations without writes) and
// waits for the frames to end.
func idleOut(t *testing.T, x *Codecs) {
	t.Helper()
	x.Sweep(spawnGo)
	x.Sweep(spawnGo)
	x.Sweep(spawnGo)
	waitFor(t, "idle frames to end", func() bool { s := x.Stats(); return s.Open == 0 && s.Encoders == 0 })
}

// compressedOn returns what a stream of x writes for p: ended with
// CloseWrite, or (end false) cut where it stands.
func compressedOn(t *testing.T, x *Codecs, alg Alg, p []byte, end bool, l StreamLimits) []byte {
	t.Helper()
	a, b := pipePair()
	ca := mustWrap(t, x, a, alg, nil, l)
	return teststream.Encode(t, a, b, ca, p, end)
}

func compressed(t *testing.T, alg Alg, p []byte, end bool) []byte {
	t.Helper()
	return compressedOn(t, tc, alg, p, end, StreamLimits{})
}

// decode feeds raw to a wrapped stream (half of it as the prefix) and
// reads it all.
func decode(t *testing.T, alg Alg, raw []byte, l StreamLimits) ([]byte, *pipeStream, error) {
	t.Helper()
	a, b := pipePair()
	cb := mustWrap(t, tc, b, alg, raw[:len(raw)/2], l)
	return teststream.Decode(a, cb, raw[len(raw)/2:])
}
