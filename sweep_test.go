package compress

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"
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
		x, _ := testCodecs(t, Config{})
		keep := make([]ends, 0, n)
		for range n {
			a, b := pipePair()
			ca, cb := mustWrap(t, x, a, alg, nil, StreamLimits{}), mustWrap(t, x, b, alg, nil, StreamLimits{})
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
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	ca, cb := mustWrap(t, x, a, Zstd, nil, StreamLimits{}), mustWrap(t, x, b, Zstd, nil, StreamLimits{})
	got := make(chan []byte)
	go func() { r, _ := io.ReadAll(cb); got <- r }()
	text := bytes.Repeat([]byte("abc "), 1000)
	_, _ = ca.Write(text)
	x.Sweep(nil)
	x.Sweep(nil)
	_, _ = ca.Write(text) // active again before two whole generations passed
	x.Sweep(nil)
	x.Sweep(nil)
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
	ca = mustWrap(t, x, a, Zstd, nil, StreamLimits{})
	go func() { _, _ = io.Copy(io.Discard, b) }()
	_, _ = ca.Write(text)
	ca.Cancel(errCancelled)
	if s := x.Stats(); s.Open != 0 || s.Encoders != 0 {
		t.Fatalf("cancel left %+v", s)
	}
}

// TestSweepSpawn: the frame ends of a sweep are handed to spawn.
func TestSweepSpawn(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	ca := mustWrap(t, x, a, Zstd, nil, StreamLimits{})
	go func() { _, _ = io.Copy(io.Discard, b) }()
	_, _ = ca.Write([]byte("x"))
	var spawned []func()
	spawn := func(f func()) { spawned = append(spawned, f) }
	for range 3 {
		x.Sweep(spawn)
	}
	if len(spawned) != 1 || x.Stats().Open != 1 {
		t.Fatalf("spawned %d, %+v", len(spawned), x.Stats())
	}
	x.Sweep(spawn) // an end already queued is not queued again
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
	for _, cfg := range []Config{{}, {Idle: -1}} {
		x, _ := testCodecs(t, cfg)
		a, b := pipePair()
		ca := mustWrap(t, x, a, Zstd, nil, StreamLimits{})
		go func() { _, _ = io.Copy(io.Discard, b) }()
		_, _ = ca.Write([]byte("x"))
		x.Sweep(nil)
		x.Sweep(nil)
		if x.Stats().Open != 1 {
			t.Fatal("ended after less than two generations")
		}
		x.Sweep(nil)
		if s := x.Stats(); (s.Open == 0) != (cfg.Idle >= 0) {
			t.Fatalf("after two whole generations with idle %v: %+v", cfg.Idle, s)
		}
		ca.Cancel(errCancelled)
	}
}

func TestRunSweeper(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, _ := testCodecs(t, Config{})
		a, b := pipePair()
		ca := mustWrap(t, x, a, Zstd, nil, StreamLimits{})
		defer ca.Cancel(errCancelled)
		go func() { _, _ = io.Copy(io.Discard, b) }()
		if _, err := ca.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		x.RunSweeper(ctx, func(f func()) {
			f()
			cancel()
		})
		if g, stats := x.gen.Load(), x.Stats(); g != 3 || stats.Open != 0 || stats.Encoders != 0 {
			t.Fatalf("after %d sweeps: %+v", g, stats)
		}
	})
}

func TestSweepCancelsStallBeforeInlineFrameEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, _ := testCodecs(t, Config{Idle: time.Nanosecond})
		peer, wire := pipePair()
		header := append([]byte(zstdMagic), 0, windowDesc(minWindow))
		c := mustWrap(t, x, wire, Zstd, header, StreamLimits{})

		read := make(chan error, 1)
		go func() { _, err := c.Read(make([]byte, 1)); read <- err }()
		synctest.Wait()

		for range stallGens - 1 {
			x.Sweep(nil)
		}
		drained := make(chan error, 1)
		go func() { _, err := peer.Read(make([]byte, 64)); drained <- err }()
		if _, err := c.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if err := <-drained; err != nil {
			t.Fatal(err)
		}
		x.Sweep(nil)

		swept := make(chan struct{})
		go func() { x.Sweep(nil); close(swept) }()
		synctest.Wait()
		select {
		case <-swept:
		default:
			c.Cancel(errCancelled)
			<-swept
			t.Fatal("idle frame end blocked the stall cancellation")
		}
		if err := <-read; err == nil {
			t.Fatal("stalled read returned without an error")
		}
		if err := peer.Cause(); !errors.Is(err, errStalled) {
			t.Fatal(err)
		}
		if stats := x.Stats(); stats != (Stats{}) {
			t.Fatal(stats)
		}
	})
}
