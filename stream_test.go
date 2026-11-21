package compress

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"
)

// TestRoundTrip sends data both ways at once with half-close, small writes
// and an empty direction, for every algorithm; a large transfer checks
// flushing and windows.
func TestRoundTrip(t *testing.T) {
	for _, alg := range tc.Algs() {
		for _, n := range []int{0, 1, 70 << 10, 4 << 20} {
			ca, cb, _ := pair(t, alg)
			up, down := payload(n), payload(n/3)
			errc := make(chan error, 2)
			send := func(s Stream, p []byte) {
				for len(p) > 0 {
					k := min(len(p), 1+len(p)%33000)
					if _, err := s.Write(p[:k]); err != nil {
						errc <- err
						return
					}
					p = p[k:]
				}
				errc <- s.CloseWrite()
			}
			go send(ca, up)
			go send(cb, down)
			gotUp, err1 := io.ReadAll(cb)
			gotDown, err2 := io.ReadAll(ca)
			if err1 != nil || err2 != nil || <-errc != nil || <-errc != nil {
				t.Fatalf("alg %v n %d: %v %v", alg, n, err1, err2)
			}
			if !bytes.Equal(gotUp, up) || !bytes.Equal(gotDown, down) {
				t.Fatalf("alg %v n %d: data differs", alg, n)
			}
			_ = ca.Close()
			_ = cb.Close()
		}
	}
}

// TestFlushPerWrite: each Write is readable before the next one is sent
// (no waiting for more input).
func TestFlushPerWrite(t *testing.T) {
	for _, alg := range tc.Algs() {
		ca, cb, a := pair(t, alg)
		for i := range 3 {
			msg := []byte{'m', byte('0' + i)}
			go func() { _, _ = ca.Write(msg) }()
			got := make([]byte, 2)
			if _, err := io.ReadFull(cb, got); err != nil || !bytes.Equal(got, msg) {
				t.Fatalf("alg %v: %q %v", alg, got, err)
			}
		}
		ca.Cancel(errCancelled)
		if _, err := ca.Write([]byte("x")); err == nil {
			t.Fatalf("alg %v: write after cancel", alg)
		}
		if !errors.Is(a.Cause(), errCancelled) {
			t.Fatalf("alg %v: cause %v", alg, a.Cause())
		}
	}
}

func TestPrefix(t *testing.T) {
	for _, alg := range tc.Algs() {
		raw := compressed(t, alg, []byte("early bytes and more"), true)
		got, _, err := decode(t, alg, raw, Limits{})
		if err != nil || string(got) != "early bytes and more" {
			t.Fatalf("alg %v: %q %v", alg, got, err)
		}
	}
}

// TestBadInput: invalid, truncated, over-window and over-ratio input
// cancel the transport with a cause that wraps ErrCorrupt.
func TestBadInput(t *testing.T) {
	corrupt := func(what string, peer *pipeStream, err error) {
		t.Helper()
		if !errors.Is(err, ErrCorrupt) || !errors.Is(peer.Cause(), ErrCorrupt) {
			t.Errorf("%s: %v, cause %v", what, err, peer.Cause())
		}
	}
	p := payload(200 << 10)
	for _, alg := range tc.Algs() {
		full := compressed(t, alg, p, true)
		cases := map[string][]byte{
			"garbage": bytes.Repeat([]byte{0xff, 0x13, 0x00, 0x7e}, 64),
			"cut":     full[:len(full)-len(full)/3],
		}
		if alg == Zstd { // a stream has at least one frame; frames end on idleness or CloseWrite
			cases["empty"] = nil
			cases["unended"] = compressed(t, alg, runs(200<<10), false)
		}
		for name, raw := range cases {
			_, peer, err := decode(t, alg, raw, Limits{})
			corrupt(alg.String()+" "+name, peer, err)
		}
	}
	// Ratio: 20 MiB of one byte are a few KiB for both fakes.
	zeros := runs(20 << 20)
	for _, alg := range tc.Algs() {
		raw := compressed(t, alg, zeros, true)
		if len(raw) > len(zeros)/10 {
			t.Fatalf("alg %v: fake did not compress: %d bytes", alg, len(raw))
		}
		_, peer, err := decode(t, alg, raw, Limits{MaxRatio: 1})
		corrupt(alg.String()+" ratio", peer, err)
		if got, _, err := decode(t, alg, raw, Limits{MaxRatio: -1}); err != nil || len(got) != len(zeros) {
			t.Errorf("alg %v unlimited ratio: %d %v", alg, len(got), err)
		}
	}
	// Window: the encoder's 64 KiB window exceeds a 32 KiB limit.
	raw := compressed(t, Zstd, payload(2<<20), true)
	_, peer, err := decode(t, Zstd, raw, Limits{RecvWindow: 32 << 10})
	corrupt("zstd window", peer, err)
	if !errors.Is(err, errWindow) {
		t.Errorf("zstd window: %v", err)
	}
	// A window the declaration allows passes.
	if got, _, err := decode(t, Zstd, raw, Limits{RecvWindow: 64 << 10}); err != nil || len(got) != 2<<20 {
		t.Errorf("zstd window at the limit: %d %v", len(got), err)
	}
}

// A zstd stream's skippable frames are skipped, several frames read in
// order, and what follows a frame that is not one is corrupt.
func TestFrames(t *testing.T) {
	one := compressed(t, Zstd, []byte("one"), true)
	skip := []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3}
	raw := append(append(append(append([]byte{}, skip...), one...), skip...), one...)
	if got, _, err := decode(t, Zstd, raw, Limits{}); err != nil || string(got) != "oneone" {
		t.Fatalf("frames: %q %v", got, err)
	}
	if _, _, err := decode(t, Zstd, append(append([]byte{}, one...), 0x00, 0x01, 0x02, 0x03), Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing garbage: %v", err)
	}
	if _, _, err := decode(t, Zstd, append(append([]byte{}, one...), skip[:6]...), Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("cut skippable frame: %v", err)
	}
	// A stream that wrote nothing still ends with one frame.
	empty := compressed(t, Zstd, nil, true)
	if len(empty) == 0 {
		t.Fatal("empty zstd stream without a frame")
	}
	if got, _, err := decode(t, Zstd, empty, Limits{}); err != nil || len(got) != 0 {
		t.Fatalf("empty: %q %v", got, err)
	}
	// Tiny frames (a window below 1 KiB) are single-segment frames.
	tiny := compressedOn(t, tc, Zstd, payload(3000), true, Limits{PeerWindow: 100})
	if got, _, err := decode(t, Zstd, tiny, Limits{RecvWindow: 100}); err != nil || !bytes.Equal(got, payload(3000)) {
		t.Fatalf("tiny frames: %v", err)
	}
	if got, _, err := decode(t, Zstd, compressedOn(t, tc, Zstd, nil, true, Limits{PeerWindow: 100}), Limits{RecvWindow: 100}); err != nil || len(got) != 0 {
		t.Fatalf("tiny empty frame: %q %v", got, err)
	}
}

func TestTransport(t *testing.T) {
	// A transport reset is passed through, not turned into ErrCorrupt.
	a, b := pipePair()
	cb := mustWrap(t, tc, b, Snappy, nil, Limits{})
	go a.Cancel(errCancelled)
	if _, err := io.ReadAll(cb); err == nil || errors.Is(err, ErrCorrupt) || !errors.Is(b.Cause(), errCancelled) {
		t.Fatalf("reset: %v %v", err, b.Cause())
	}
	// Close finishes the compressed stream: the peer reads a clean end.
	for _, alg := range tc.Algs() {
		ca, cb, _ := pair(t, alg)
		go func() { _, _ = ca.Write([]byte("bye")); _ = ca.Close() }()
		if got, err := io.ReadAll(cb); err != nil || string(got) != "bye" {
			t.Fatalf("alg %v close: %q %v", alg, got, err)
		}
		if _, err := cb.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatalf("alg %v read after end: %v", alg, err)
		}
	}
	// Writes after CloseWrite fail; Close is repeatable.
	ca, peer, _ := pair(t, Zstd)
	go func() { _, _ = io.Copy(io.Discard, peer) }()
	if err := ca.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := ca.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write after CloseWrite: %v", err)
	}
	_ = ca.Close()
	_ = ca.Close()
	if _, err := ca.Read(make([]byte, 1)); err == nil {
		t.Fatal("read after Close")
	}
	if n, err := ca.Read(nil); n != 0 || err == nil {
		t.Fatalf("empty read after Close: %d %v", n, err)
	}
}

// A passthrough direction (no encoder slot, or incompressible input) is
// decodable and costs a few bytes per block, whatever the engine.
func TestPassthrough(t *testing.T) {
	x, z := testCodecs(t, false)
	rnd := random(300 << 10)
	for _, alg := range x.Algs() {
		raw := compressedOn(t, x, alg, rnd, true, Limits{})
		if len(raw) < len(rnd) || len(raw) > len(rnd)+len(rnd)/50+100 {
			t.Errorf("alg %v: %d -> %d", alg, len(rnd), len(raw))
		}
		if got, _, err := decode(t, alg, raw, Limits{}); err != nil || !bytes.Equal(got, rnd) {
			t.Errorf("alg %v: decode: %v", alg, err)
		}
	}
	// With a free slot the data is compressed; with none not even an
	// encoder is made.
	if raw := compressedOn(t, x, Zstd, runs(100<<10), true, Limits{}); len(raw) > 1<<10 {
		t.Fatalf("a free slot: %d bytes", len(raw))
	}
	x.encoders.Store(DefaultStreams)
	n := z.encoders.Load()
	raw := compressedOn(t, x, Zstd, runs(100<<10), true, Limits{})
	if len(raw) < 100<<10 || z.encoders.Load() != n {
		t.Fatalf("slots taken: %d bytes, %d new encoders", len(raw), z.encoders.Load()-n)
	}
	x.encoders.Store(0)
}

// An engine that returns an error fails the Write, not the process, and
// gives its slot back.
func TestEngineErrors(t *testing.T) {
	x, z := testCodecs(t, false)
	z.encErr = errFakeEngine
	sink, peer := pipePair()
	go func() { _, _ = io.Copy(io.Discard, peer) }()
	ca := mustWrap(t, x, sink, Zstd, nil, Limits{})
	if _, err := ca.Write([]byte("x")); !errors.Is(err, errFakeEngine) {
		t.Fatalf("encoder failure: %v", err)
	}
	if s := x.Stats(); s.Encoders != 0 || s.Open != 0 {
		t.Fatalf("slot kept: %+v", s)
	}
	ca.Cancel(errCancelled)

	z.encErr, z.decErr = nil, errFakeEngine
	raw := compressedOn(t, x, Zstd, []byte("data"), true, Limits{})
	a, b := pipePair()
	cb := mustWrap(t, x, b, Zstd, nil, Limits{})
	go func() { _, _ = a.Write(raw); _ = a.CloseWrite() }()
	if _, err := io.ReadAll(cb); !errors.Is(err, errFakeEngine) {
		t.Fatalf("decoder failure: %v", err)
	}
	if s := x.Stats(); s.Receiving != 0 {
		t.Fatalf("decoder kept: %+v", s)
	}
}

// TestSnappyChecksum: a chunk whose CRC does not match is corrupt.
func TestSnappyChecksum(t *testing.T) {
	b := make([]byte, 64)
	copy(b[8:], "hello")
	raw := append(append([]byte{}, snappyID...), snappyChunk(b, 0x01, []byte("hello"), 5)...)
	if got, _, err := decode(t, Snappy, raw, Limits{}); err != nil || string(got) != "hello" {
		t.Fatalf("good chunk: %q %v", got, err)
	}
	raw[len(raw)-1] ^= 1
	if _, _, err := decode(t, Snappy, raw, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad checksum: %v", err)
	}
}

// Snappy chunks: skippable chunks are skipped, reserved types and bad
// lengths are corrupt.
func TestSnappyChunks(t *testing.T) {
	b := make([]byte, 64)
	copy(b[8:], "hello")
	id := snappyID
	chunk := snappyChunk(b, 0x01, []byte("hello"), 5)
	good := append(append([]byte{}, id...), chunk...)
	skipped := append(append(append([]byte{}, id...), 0x80, 3, 0, 0, 9, 9, 9), chunk...)
	if got, _, err := decode(t, Snappy, skipped, Limits{}); err != nil || string(got) != "hello" {
		t.Fatalf("skippable chunk: %q %v", got, err)
	}
	for name, raw := range map[string][]byte{
		"reserved":  append(append([]byte{}, id...), 0x02, 0, 0, 0),
		"short":     append(append([]byte{}, id...), 0x01, 2, 0, 0, 1, 2),
		"too long":  append(append([]byte{}, id...), 0x01, 0xff, 0xff, 0xff),
		"bad id":    append([]byte{0xff, 0x06, 0x00, 0x00, 's', 'N', 'a', 'P', 'p', 'X'}, chunk...),
		"id length": {0xff, 0x05, 0x00, 0x00},
		"cut chunk": good[:len(good)-2],
		"cut skip":  append(append([]byte{}, id...), 0x80, 9, 0, 0, 1),
	} {
		if _, _, err := decode(t, Snappy, raw, Limits{}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A compressed chunk that decodes to more than a chunk holds, or that
	// is not a valid block, is corrupt.
	huge := snappyChunk(b, 0x00, nil, copy(b[8:], []byte{0xff, 0xff, 0xff, 0x7f, 0x00, 'x'}))
	if _, _, err := decode(t, Snappy, append(append([]byte{}, id...), huge...), Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("oversized block: %v", err)
	}
}

// TestLongRawFrame: a passthrough frame of any length is read with
// bounded memory (it streams; nothing waits for the frame end).
func TestLongRawFrame(t *testing.T) {
	a, b := pipePair()
	cb := mustWrap(t, tc, b, Zstd, nil, Limits{RecvWindow: 16 << 10})
	go func() {
		_, _ = a.Write(append(append([]byte{}, zstdMagic...), 0x00, windowDesc(16<<10)))
		h := 1024 << 3 // raw, not last
		blk := append([]byte{byte(h), byte(h >> 8), 0}, make([]byte, 1024)...)
		for range 20000 {
			if _, err := a.Write(blk); err != nil {
				return
			}
		}
		_, _ = a.Write(zstdRawEnd)
		_ = a.CloseWrite()
	}()
	h0 := heapNow()
	n, err := io.Copy(io.Discard, cb)
	if err != nil || n != 20000*1024 {
		t.Fatalf("long frame: %d %v", n, err)
	}
	if grew := heapNow() - h0; grew > 1<<20 {
		t.Fatalf("long frame kept %d B", grew)
	}
}

var errGone = errors.New("transport gone")

// failAfter is a stream whose writes fail after n.
type failAfter struct {
	Stream
	n int
}

func (f *failAfter) Write(p []byte) (int, error) {
	if f.n == 0 {
		return 0, errGone
	}
	f.n--
	return len(p), nil
}

// TestWriteReportsSent: when p went out and only the frame end after the
// adaptive skip failed, Write reports len(p) with the error.
func TestWriteReportsSent(t *testing.T) {
	// The fake encoder writes the frame header and the block together:
	// the first write succeeds, the frame end fails.
	ca := mustWrap(t, tc, &failAfter{n: 1}, Zstd, nil, Limits{})
	p := random(judgeBytes)
	if n, err := ca.Write(p); n != len(p) || err == nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	// A failing transport fails the write and is reported again.
	cb := mustWrap(t, tc, &failAfter{n: 0}, Snappy, nil, Limits{})
	if n, err := cb.Write([]byte("x")); n != 0 || err == nil {
		t.Fatalf("snappy Write = %d, %v", n, err)
	}
}

// TestDecoderAtFrameEnd: a reader that took exactly a frame's data holds
// no decoder, even before it reads again (the probe at the frame end).
func TestDecoderAtFrameEnd(t *testing.T) {
	x, _ := testCodecs(t, false)
	a, b := pipePair()
	ca := mustWrap(t, x, a, Zstd, nil, Limits{PeerWindow: 512}) // frames of one last block
	cb := mustWrap(t, x, b, Zstd, nil, Limits{})
	transfer(t, ca, cb, []byte("one frame"))
	if cb.(*stream).dec != nil || x.Stats().Receiving != 0 {
		t.Fatal("decoder held after the frame's data was read")
	}
	ca.Cancel(errCancelled)
}

// TestJudgeEncodedOnly: bytes sent passthrough while the slots were full
// do not count towards the adaptive skip.
func TestJudgeEncodedOnly(t *testing.T) {
	for _, alg := range tc.Algs() {
		x, _ := testCodecs(t, false)
		a, b := pipePair()
		ca := mustWrap(t, x, a, alg, nil, Limits{})
		cnt := make(chan int)
		go func() { r, _ := io.ReadAll(b); cnt <- len(r) }()
		text := runs(80000)
		x.encoders.Store(DefaultStreams) // every slot taken
		_, _ = ca.Write(text)
		x.encoders.Store(0)
		for range 10 {
			_, _ = ca.Write(text)
		}
		_ = ca.CloseWrite()
		if n := <-cnt; n > 2*len(text) || ca.(*stream).raw {
			t.Fatalf("alg %v: %d bytes for 11 × %d, raw %v", alg, n, len(text), ca.(*stream).raw)
		}
	}
}

// TestAdaptiveSkipFake: the first 64 KiB through the encoder decide:
// incompressible input is passthrough from then on, compressible stays
// compressed.
func TestAdaptiveSkipFake(t *testing.T) {
	for _, alg := range tc.Algs() {
		for _, c := range []struct {
			name  string
			first []byte
			skip  bool
		}{
			{"random", random(judgeBytes), true},
			{"random short", random(judgeBytes - 1), false},
			{"runs", runs(judgeBytes), false},
		} {
			x, _ := testCodecs(t, false)
			a, b := pipePair()
			ca := mustWrap(t, x, a, alg, nil, Limits{})
			out := make(chan []byte)
			go func() { r, _ := io.ReadAll(b); out <- r }()
			zeros := runs(200 << 10)
			_, _ = ca.Write(c.first)
			_, _ = ca.Write(zeros)
			skipped := ca.(*stream).raw
			_ = ca.CloseWrite()
			raw := <-out
			if skipped != c.skip || (len(raw) > len(zeros)) != c.skip {
				t.Errorf("alg %v %s: %d bytes out, skipped %v", alg, c.name, len(raw), skipped)
			}
			if got, _, err := decode(t, alg, raw, Limits{}); err != nil || !bytes.Equal(got, append(append([]byte{}, c.first...), zeros...)) {
				t.Errorf("alg %v %s: decode: %v", alg, c.name, err)
			}
		}
	}
}

// TestPeerWindow: every frame keeps to the window the peer declared, the
// passthrough frames too, below 1 KiB as well; the session's declaration
// is the hard receive limit; low memory declares 64 KiB.
func TestPeerWindow(t *testing.T) {
	p := payload(1 << 20)
	if _, _, err := decode(t, Zstd, compressed(t, Zstd, p, true), Limits{RecvWindow: 16 << 10}); err == nil {
		t.Fatal("a 64 KiB window passed a 16 KiB limit")
	}
	for _, w := range []uint64{512, 1000, 8 << 10, 16 << 10} {
		for _, raw := range []bool{false, true} {
			a, b := pipePair()
			ca := mustWrap(t, tc, a, Zstd, nil, Limits{PeerWindow: w})
			ca.(*stream).raw = raw
			out := make(chan []byte)
			go func() { r, _ := io.ReadAll(b); out <- r }()
			for i := 0; i < len(p); i += 70000 {
				_, _ = ca.Write(p[i:min(i+70000, len(p))])
			}
			_ = ca.CloseWrite()
			enc := <-out
			if got, _, err := decode(t, Zstd, enc, Limits{RecvWindow: w}); err != nil || !bytes.Equal(got, p) {
				t.Fatalf("window %d raw %v: %v", w, raw, err)
			}
		}
	}
	// The declaration is enforced exactly, not rounded to a power of two.
	if _, _, err := decode(t, Zstd, compressedOn(t, tc, Zstd, p, true, Limits{PeerWindow: 1024}), Limits{RecvWindow: 1000}); err == nil {
		t.Fatal("a 1024-byte window passed a 1000-byte limit")
	}
	// A low-memory receiver refuses a frame above its 64 KiB declaration.
	lc, _ := testCodecs(t, true)
	frame := append(append(append([]byte{}, zstdMagic...), 0x00, windowDesc(8<<20)), zstdRawEnd...)
	a, b := pipePair()
	cb := mustWrap(t, lc, b, Zstd, nil, Limits{})
	go func() { _, _ = a.Write(frame); _ = a.CloseWrite() }()
	if _, err := cb.Read(make([]byte, 1)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("low memory took an 8 MiB window: %v", err)
	}
}

// TestCloseDuringIdleEnd: Close while an idle frame end holds the write
// side waits for it and ends the stream cleanly, encoder and slot given
// back.
func TestCloseDuringIdleEnd(t *testing.T) {
	x, _ := testCodecs(t, false)
	a, b := pipePair()
	ca := mustWrap(t, x, a, Zstd, nil, Limits{})
	cb := mustWrap(t, x, b, Zstd, nil, Limits{})
	got := make(chan error, 1)
	go func() { _, err := io.ReadAll(cb); got <- err }()
	_, _ = ca.Write([]byte("data"))
	c := ca.(*stream)
	c.wmu.Lock() // as idleEnd does
	c.endHeld.Store(true)
	closed := make(chan struct{})
	go func() { _ = ca.Close(); close(closed) }()
	waitFor(t, "Close to start", c.closed.Load)
	_ = c.endFrame()
	c.dropIfClosed()
	c.endHeld.Store(false)
	c.wmu.Unlock()
	<-closed
	if err := <-got; err != nil {
		t.Fatalf("peer: %v", err)
	}
	if s := x.Stats(); s.Encoders != 0 || s.Open != 0 {
		t.Fatalf("%+v", s)
	}
}

// TestStalledFrame: a peer that opens a frame and never ends it cannot pin
// the decoder: after 3 × the idle time without new bytes while the reader
// waits, the stream is reset with ErrCorrupt and the decoder goes back. A
// reader that does not read is not the peer's fault and is left alone.
func TestStalledFrame(t *testing.T) {
	open := append(append([]byte{}, zstdMagic...), 0x00, windowDesc(16<<10))
	h := 5 << 3 // raw, not last
	open = append(open, byte(h), byte(h>>8), byte(h>>16), 'h', 'e', 'l', 'l', 'o')

	x, _ := testCodecs(t, false)
	a, b := pipePair()
	cb := mustWrap(t, x, b, Zstd, nil, Limits{})
	go func() { _, _ = a.Write(open) }()
	if _, err := io.ReadFull(cb, make([]byte, 5)); err != nil {
		t.Fatal("first block")
	}
	errc := make(chan error, 1)
	go func() { _, err := cb.Read(make([]byte, 1)); errc <- err }()
	waitFor(t, "the reader to wait", func() bool { return cb.(*stream).rwait.Load() })
	for range stallGens {
		x.Sweep(nil, Limits{})
	}
	select {
	case err := <-errc:
		t.Fatalf("reset too early: %v", err)
	default:
	}
	x.Sweep(nil, Limits{})
	select {
	case err := <-errc:
		if err == nil || !errors.Is(a.Cause(), ErrCorrupt) {
			t.Fatalf("stalled frame: %v, cause %v", err, a.Cause())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stalled frame not reset")
	}
	waitFor(t, "the decoder", func() bool { return x.Stats().Receiving == 0 })

	// A reader that does not read: never reset.
	a, b = pipePair()
	cb = mustWrap(t, x, b, Zstd, nil, Limits{})
	go func() { _, _ = a.Write(open) }()
	if _, err := io.ReadFull(cb, make([]byte, 2)); err != nil {
		t.Fatal(err)
	}
	for range 3 * stallGens {
		x.Sweep(nil, Limits{})
	}
	if a.Cause() != nil {
		t.Fatal("a slow reader's stream was reset")
	}
	cb.Cancel(errCancelled)
	if s := x.Stats(); s.Receiving != 0 {
		t.Fatalf("%d streams left in the receive set", s.Receiving)
	}
}
