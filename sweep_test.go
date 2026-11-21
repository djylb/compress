package compress

import (
	"bytes"
	"io"
	"testing"
)

// TestIdleStreamsHoldNoCodec: 1000 live streams that carried data both
// ways and then went idle hold no codec state once the sweeper ended
// their frames: no encoder or open frame, no decoder held and no buffer
// out of the pool. (Asserted on the accounting: a heap difference over a
// thousand streams also measures the pools' idle objects and the test
// readers' own buffers.)
func TestIdleStreamsHoldNoCodec(t *testing.T) {
	const n = 1000
	for _, alg := range tc.Algs() {
		p := payload(40 << 10)
		x, _ := testCodecs(t, false)
		keep := make([]ends, 0, n)
		for range n {
			a, b := pipePair()
			ca, cb := mustWrap(t, x, a, alg, nil, Limits{}), mustWrap(t, x, b, alg, nil, Limits{})
			go func() { _, _ = io.Copy(io.Discard, cb) }() // live readers, as a relay has
			go func() { _, _ = io.Copy(io.Discard, ca) }()
			_, _ = ca.Write(p)
			_, _ = cb.Write(p[:3000])
			keep = append(keep, ends{ca, cb})
		}
		if s := x.Stats(); alg == Zstd && (s.Encoders != DefaultStreams || s.Open != 2*n) {
			t.Fatalf("zstd before the sweep: %+v", s) // the others are passthrough frames
		}
		idleOut(t, x)
		waitFor(t, "the readers to give back their state", func() bool {
			s := x.Stats()
			return s.Receiving == 0 && s.Buffers == 0
		})
		if s := x.Stats(); s != (Stats{}) {
			t.Fatalf("alg %v: idle streams hold %+v", alg, s)
		}
		cancelAll(keep)
	}
}

// TestSweep: a frame ends only after a whole sweep generation without
// writes; the stream goes on in a new frame and the peer reads it all.
func TestSweep(t *testing.T) {
	x, _ := testCodecs(t, false)
	a, b := pipePair()
	ca, cb := mustWrap(t, x, a, Zstd, nil, Limits{}), mustWrap(t, x, b, Zstd, nil, Limits{})
	got := make(chan []byte)
	go func() { r, _ := io.ReadAll(cb); got <- r }()
	text := bytes.Repeat([]byte("abc "), 1000)
	_, _ = ca.Write(text)
	x.Sweep(nil, Limits{})
	x.Sweep(nil, Limits{})
	_, _ = ca.Write(text) // active again before two whole generations passed
	x.Sweep(nil, Limits{})
	x.Sweep(nil, Limits{})
	if s := x.Stats(); s.Open != 1 || s.Encoders != 1 {
		t.Fatalf("an active frame ended: %+v", s)
	}
	idleOut(t, x)
	_, _ = ca.Write(text) // a new frame
	if x.Stats().Open != 1 {
		t.Fatal("no new frame")
	}
	_ = ca.CloseWrite()
	if r := <-got; !bytes.Equal(r, bytes.Repeat(text, 3)) {
		t.Fatalf("read %d bytes", len(r))
	}
	if s := x.Stats(); s.Open != 0 || s.Encoders != 0 {
		t.Fatalf("CloseWrite left the frame open: %+v", s)
	}
	ca.Cancel(errCancelled)
	// Cancel drops an open frame from the sweeper's set.
	a, b = pipePair()
	ca = mustWrap(t, x, a, Zstd, nil, Limits{})
	go func() { _, _ = io.Copy(io.Discard, b) }()
	_, _ = ca.Write(text)
	ca.Cancel(errCancelled)
	if s := x.Stats(); s.Open != 0 || s.Encoders != 0 {
		t.Fatalf("cancel left %+v", s)
	}
}

// TestSweepSpawn: the frame ends of a sweep are handed to spawn.
func TestSweepSpawn(t *testing.T) {
	x, _ := testCodecs(t, false)
	a, b := pipePair()
	ca := mustWrap(t, x, a, Zstd, nil, Limits{})
	go func() { _, _ = io.Copy(io.Discard, b) }()
	_, _ = ca.Write([]byte("x"))
	var spawned []func()
	spawn := func(f func()) { spawned = append(spawned, f) }
	for range 3 {
		x.Sweep(spawn, Limits{})
	}
	if len(spawned) != 1 || x.Stats().Open != 1 {
		t.Fatalf("spawned %d, %+v", len(spawned), x.Stats())
	}
	x.Sweep(spawn, Limits{}) // an end already queued is not queued again
	if len(spawned) != 1 {
		t.Fatalf("queued again: %d", len(spawned))
	}
	spawned[0]()
	if s := x.Stats(); s.Open != 0 || s.Encoders != 0 {
		t.Fatalf("%+v", s)
	}
	ca.Cancel(errCancelled)
}

// TestIdleTiming: a frame ends only after two whole generations without
// writes ([idle, 1.5·idle) with a sweep every idle/2), never on idleness
// with Idle -1.
func TestIdleTiming(t *testing.T) {
	x, _ := testCodecs(t, false)
	a, b := pipePair()
	ca := mustWrap(t, x, a, Zstd, nil, Limits{})
	go func() { _, _ = io.Copy(io.Discard, b) }()
	_, _ = ca.Write([]byte("x"))
	for range 5 {
		x.Sweep(nil, Limits{Idle: -1})
	}
	if x.Stats().Open != 1 {
		t.Fatal("Idle -1 ended the frame")
	}
	_, _ = ca.Write([]byte("x"))
	x.Sweep(nil, Limits{})
	x.Sweep(nil, Limits{})
	if x.Stats().Open != 1 {
		t.Fatal("ended after less than two generations")
	}
	x.Sweep(nil, Limits{})
	if x.Stats().Open != 0 {
		t.Fatal("not ended after two whole generations")
	}
	ca.Cancel(errCancelled)
}
