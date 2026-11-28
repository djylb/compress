package conformance

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"testing"

	"github.com/djylb/compress"
	"github.com/djylb/compress/internal/teststream"
	snappyeng "github.com/djylb/compress/snappy"
	zstdeng "github.com/djylb/compress/zstd"
	"github.com/golang/snappy"
	kz "github.com/klauspost/compress/zstd"
)

// errCancelled is the cause the tests cancel with.
var errCancelled = errors.New("test: cancelled")

// judgeBytes is the part of a direction the adaptive skip judges: the
// first 64 KiB sent through the encoder.
const judgeBytes = 64 << 10

func newCodecs(tb testing.TB, config compress.Config) *compress.Codecs {
	tb.Helper()
	x, err := compress.NewCodecs(config, zstdeng.Algorithm(), snappyeng.Algorithm())
	if err != nil {
		tb.Fatal(err)
	}
	return x
}

func wrap(tb testing.TB, x *compress.Codecs, s compress.Stream, alg compress.Alg, prefix []byte, l compress.StreamLimits) compress.Stream {
	tb.Helper()
	c, err := x.Wrap(s, alg, prefix, l)
	if err != nil {
		tb.Fatal(err)
	}
	return c
}

// tc is the shared codec state of the tests.
var tc = func() *compress.Codecs {
	x, err := compress.NewCodecs(compress.Config{}, zstdeng.Algorithm(), snappyeng.Algorithm())
	if err != nil {
		panic(err)
	}
	return x
}()

func pair(t *testing.T, alg compress.Alg, l compress.StreamLimits) (compress.Stream, compress.Stream) {
	t.Helper()
	a, b := pipePair()
	return wrap(t, tc, a, alg, nil, l), wrap(t, tc, b, alg, nil, l)
}

// payload is half compressible text, half random bytes.
var payload = teststream.Payload

var randBytes = teststream.Random

// heapNow samples retained heap after two garbage collections.
func heapNow() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// transfer writes p on a and reads it on b.
var transfer = teststream.Transfer

type ends struct{ a, b compress.Stream }

func cancelAll(es []ends) {
	for _, e := range es {
		e.a.Cancel(errCancelled)
		e.b.Cancel(errCancelled)
	}
}

// waitFor polls cond for up to 5 s.
var waitFor = teststream.WaitFor

// compressedOn returns what a stream of x writes for p, ended with
// CloseWrite or (end false) cut where it stands.
func compressedOn(t *testing.T, x *compress.Codecs, alg compress.Alg, p []byte, end bool, l compress.StreamLimits) []byte {
	t.Helper()
	a, b := pipePair()
	ca := wrap(t, x, a, alg, nil, l)
	return teststream.Encode(t, a, b, ca, p, end)
}

func compressed(t *testing.T, alg compress.Alg, p []byte, end bool) []byte {
	t.Helper()
	return compressedOn(t, tc, alg, p, end, compress.StreamLimits{})
}

// decode feeds raw to a wrapped stream (half of it as the prefix) and
// reads it all.
func decode(t *testing.T, alg compress.Alg, raw []byte, l compress.StreamLimits) ([]byte, *pipeStream, error) {
	t.Helper()
	a, b := pipePair()
	cb := wrap(t, tc, b, alg, raw[:len(raw)/2], l)
	return teststream.Decode(a, cb, raw[len(raw)/2:])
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
		r = snappy.NewReader(bytes.NewReader(raw))
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("alg %v: %v", alg, err)
	}
	return got
}
