package compress

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/djylb/compress/internal/teststream"
)

// TestRoundTrip sends data both ways at once with half-close, small writes
// and an empty direction, for every algorithm; a large transfer checks
// flushing and windows.
func TestRoundTrip(t *testing.T) {
	for _, alg := range tc.Algs() {
		for _, n := range []int{0, 1, 70 << 10, 4 << 20} {
			ca, cb, _ := pair(t, alg)
			if err := teststream.RoundTrip(ca, cb, payload(n), payload(n/3)); err != nil {
				t.Fatalf("alg %v n %d: %v", alg, n, err)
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
		got, _, err := decode(t, alg, raw, StreamLimits{})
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
			_, peer, err := decode(t, alg, raw, StreamLimits{})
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
		_, peer, err := decode(t, alg, raw, StreamLimits{MaxRatio: 1})
		corrupt(alg.String()+" ratio", peer, err)
		if got, _, err := decode(t, alg, raw, StreamLimits{MaxRatio: -1}); err != nil || len(got) != len(zeros) {
			t.Errorf("alg %v unlimited ratio: %d %v", alg, len(got), err)
		}
	}
	// Window: the encoder's 64 KiB window exceeds a 32 KiB limit.
	raw := compressed(t, Zstd, payload(2<<20), true)
	_, peer, err := decode(t, Zstd, raw, StreamLimits{RecvWindow: 32 << 10})
	corrupt("zstd window", peer, err)
	if !errors.Is(err, errWindow) {
		t.Errorf("zstd window: %v", err)
	}
	// A window the declaration allows passes.
	if got, _, err := decode(t, Zstd, raw, StreamLimits{RecvWindow: 64 << 10}); err != nil || len(got) != 2<<20 {
		t.Errorf("zstd window at the limit: %d %v", len(got), err)
	}
}

// A zstd stream's skippable frames are skipped, several frames read in
// order, and what follows a frame that is not one is corrupt.
func TestFrames(t *testing.T) {
	one := compressed(t, Zstd, []byte("one"), true)
	skip := []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3}
	raw := append(append(append(append([]byte{}, skip...), one...), skip...), one...)
	if got, _, err := decode(t, Zstd, raw, StreamLimits{}); err != nil || string(got) != "oneone" {
		t.Fatalf("frames: %q %v", got, err)
	}
	if _, _, err := decode(t, Zstd, append(append([]byte{}, one...), 0x00, 0x01, 0x02, 0x03), StreamLimits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing garbage: %v", err)
	}
	if _, _, err := decode(t, Zstd, append(append([]byte{}, one...), skip[:6]...), StreamLimits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("cut skippable frame: %v", err)
	}
	// A stream that wrote nothing still ends with one frame.
	empty := compressed(t, Zstd, nil, true)
	if len(empty) == 0 {
		t.Fatal("empty zstd stream without a frame")
	}
	if got, _, err := decode(t, Zstd, empty, StreamLimits{}); err != nil || len(got) != 0 {
		t.Fatalf("empty: %q %v", got, err)
	}
	// Tiny frames (a window below 1 KiB) are single-segment frames.
	tiny := compressedOn(t, tc, Zstd, payload(3000), true, StreamLimits{PeerWindow: 100})
	if got, _, err := decode(t, Zstd, tiny, StreamLimits{RecvWindow: 100}); err != nil || !bytes.Equal(got, payload(3000)) {
		t.Fatalf("tiny frames: %v", err)
	}
	if got, _, err := decode(t, Zstd, compressedOn(t, tc, Zstd, nil, true, StreamLimits{PeerWindow: 100}), StreamLimits{RecvWindow: 100}); err != nil || len(got) != 0 {
		t.Fatalf("tiny empty frame: %q %v", got, err)
	}
}

func TestTransport(t *testing.T) {
	// A transport reset is passed through, not turned into ErrCorrupt.
	a, b := pipePair()
	cb := mustWrap(t, tc, b, Snappy, nil, StreamLimits{})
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
	x, z := testCodecs(t, Config{})
	rnd := random(300 << 10)
	for _, alg := range x.Algs() {
		raw := compressedOn(t, x, alg, rnd, true, StreamLimits{})
		if len(raw) < len(rnd) || len(raw) > len(rnd)+len(rnd)/50+100 {
			t.Errorf("alg %v: %d -> %d", alg, len(rnd), len(raw))
		}
		if got, _, err := decode(t, alg, raw, StreamLimits{}); err != nil || !bytes.Equal(got, rnd) {
			t.Errorf("alg %v: decode: %v", alg, err)
		}
	}
	// With a free slot the data is compressed; with none not even an
	// encoder is made.
	if raw := compressedOn(t, x, Zstd, runs(100<<10), true, StreamLimits{}); len(raw) > 1<<10 {
		t.Fatalf("a free slot: %d bytes", len(raw))
	}
	x.encoders.Store(DefaultStreams)
	n := z.encoders.Load()
	raw := compressedOn(t, x, Zstd, runs(100<<10), true, StreamLimits{})
	if len(raw) < 100<<10 || z.encoders.Load() != n {
		t.Fatalf("slots taken: %d bytes, %d new encoders", len(raw), z.encoders.Load()-n)
	}
	x.encoders.Store(0)
}

// An engine that returns an error fails the Write, not the process, and
// gives its slot back.
func TestEngineErrors(t *testing.T) {
	x, z := testCodecs(t, Config{})
	z.encErr = errFakeEngine
	sink, peer := pipePair()
	defer sink.Cancel(errCancelled)
	ca := mustWrap(t, x, sink, Zstd, nil, StreamLimits{})
	if _, err := ca.Write([]byte("x")); !errors.Is(err, errFakeEngine) {
		t.Fatalf("encoder failure: %v", err)
	}
	if s := x.Stats(); s.Encoders != 0 || s.Open != 0 {
		t.Fatalf("slot kept: %+v", s)
	}
	if err := ca.CloseWrite(); !errors.Is(err, errFakeEngine) {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("peer after failed write: %v", err)
	}

	z.encErr, z.decErr = nil, errFakeEngine
	raw := compressedOn(t, x, Zstd, []byte("data"), true, StreamLimits{})
	a, b := pipePair()
	cb := mustWrap(t, x, b, Zstd, nil, StreamLimits{})
	go func() { _, _ = a.Write(raw); _ = a.CloseWrite() }()
	if _, err := io.ReadAll(cb); !errors.Is(err, errFakeEngine) || errors.Is(err, ErrCorrupt) || !errors.Is(a.Cause(), errFakeEngine) || errors.Is(a.Cause(), ErrCorrupt) {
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
	if got, _, err := decode(t, Snappy, raw, StreamLimits{}); err != nil || string(got) != "hello" {
		t.Fatalf("good chunk: %q %v", got, err)
	}
	raw[len(raw)-1] ^= 1
	if _, _, err := decode(t, Snappy, raw, StreamLimits{}); !errors.Is(err, ErrCorrupt) {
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
	if got, _, err := decode(t, Snappy, skipped, StreamLimits{}); err != nil || string(got) != "hello" {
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
		if _, _, err := decode(t, Snappy, raw, StreamLimits{}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A compressed chunk that decodes to more than a chunk holds, or that
	// is not a valid block, is corrupt.
	huge := snappyChunk(b, 0x00, nil, copy(b[8:], []byte{0xff, 0xff, 0xff, 0x7f, 0x00, 'x'}))
	if _, _, err := decode(t, Snappy, append(append([]byte{}, id...), huge...), StreamLimits{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("oversized block: %v", err)
	}
}

// TestLongRawFrame: a passthrough frame of any length is read with
// bounded memory (it streams; nothing waits for the frame end).
func TestLongRawFrame(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	defer a.Cancel(errCancelled)
	const blocks = 20000
	h := 1024 << 3 // raw, not last
	blk := append([]byte{byte(h), byte(h >> 8), 0}, make([]byte, 1024)...)
	first := append(append([]byte{}, zstdMagic...), 0x00, windowDesc(16<<10))
	cb := mustWrap(t, x, b, Zstd, append(first, blk...), StreamLimits{RecvWindow: 16 << 10})
	// Supply the rest only after the caller has received the first block.
	delivered := make(chan error, 1)
	go func() {
		_, err := io.CopyN(io.Discard, cb, 1024)
		delivered <- err
	}()
	select {
	case err := <-delivered:
		if err != nil || x.Stats().Receiving != 1 {
			t.Fatalf("first block: %v %+v", err, x.Stats())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first block waited for more frame data")
	}
	go func() {
		for range blocks - 1 {
			if _, err := a.Write(blk); err != nil {
				return
			}
		}
		_, _ = a.Write(zstdRawEnd)
		_ = a.CloseWrite()
	}()
	n, err := io.Copy(io.Discard, cb)
	if err != nil || n != (blocks-1)*1024 {
		t.Fatalf("long frame: %d %v", n, err)
	}
	if stats := x.Stats(); stats != (Stats{}) {
		t.Fatalf("frame ended: %+v", stats)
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
	ca := mustWrap(t, tc, &failAfter{n: 1}, Zstd, nil, StreamLimits{})
	p := random(judgeBytes)
	if n, err := ca.Write(p); n != len(p) || err == nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	// A failing transport fails the write and is reported again.
	cb := mustWrap(t, tc, &failAfter{n: 0}, Snappy, nil, StreamLimits{})
	if n, err := cb.Write([]byte("x")); n != 0 || err == nil {
		t.Fatalf("snappy Write = %d, %v", n, err)
	}
}

// TestDecoderAtFrameEnd: a reader that took exactly a frame's data holds
// no decoder, even before it reads again (the probe at the frame end).
func TestDecoderAtFrameEnd(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	ca := mustWrap(t, x, a, Zstd, nil, StreamLimits{PeerWindow: 512}) // frames of one last block
	cb := mustWrap(t, x, b, Zstd, nil, StreamLimits{})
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
		x, _ := testCodecs(t, Config{})
		a, b := pipePair()
		ca := mustWrap(t, x, a, alg, nil, StreamLimits{})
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
			x, _ := testCodecs(t, Config{})
			a, b := pipePair()
			ca := mustWrap(t, x, a, alg, nil, StreamLimits{})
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
			if got, _, err := decode(t, alg, raw, StreamLimits{}); err != nil || !bytes.Equal(got, append(append([]byte{}, c.first...), zeros...)) {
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
	if _, _, err := decode(t, Zstd, compressed(t, Zstd, p, true), StreamLimits{RecvWindow: 16 << 10}); err == nil {
		t.Fatal("a 64 KiB window passed a 16 KiB limit")
	}
	for _, w := range []int64{512, 1000, 8 << 10, 16 << 10} {
		for _, raw := range []bool{false, true} {
			a, b := pipePair()
			ca := mustWrap(t, tc, a, Zstd, nil, StreamLimits{PeerWindow: w})
			ca.(*stream).raw = raw
			out := make(chan []byte)
			go func() { r, _ := io.ReadAll(b); out <- r }()
			for i := 0; i < len(p); i += 70000 {
				_, _ = ca.Write(p[i:min(i+70000, len(p))])
			}
			_ = ca.CloseWrite()
			enc := <-out
			if got, _, err := decode(t, Zstd, enc, StreamLimits{RecvWindow: w}); err != nil || !bytes.Equal(got, p) {
				t.Fatalf("window %d raw %v: %v", w, raw, err)
			}
		}
	}
	// The declaration is enforced exactly, not rounded to a power of two.
	if _, _, err := decode(t, Zstd, compressedOn(t, tc, Zstd, p, true, StreamLimits{PeerWindow: 1024}), StreamLimits{RecvWindow: 1000}); err == nil {
		t.Fatal("a 1024-byte window passed a 1000-byte limit")
	}
	// A low-memory receiver refuses a frame above its 64 KiB declaration.
	lc, _ := testCodecs(t, Config{Low: true})
	frame := append(append(append([]byte{}, zstdMagic...), 0x00, windowDesc(8<<20)), zstdRawEnd...)
	a, b := pipePair()
	cb := mustWrap(t, lc, b, Zstd, nil, StreamLimits{})
	go func() { _, _ = a.Write(frame); _ = a.CloseWrite() }()
	if _, err := cb.Read(make([]byte, 1)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("low memory took an 8 MiB window: %v", err)
	}
}

// observedWrite signals when the compressed bytes reach the blocking pipe.
type observedWrite struct {
	Stream
	entered chan struct{}
}

func (w *observedWrite) Write(p []byte) (int, error) {
	select {
	case w.entered <- struct{}{}:
	default:
	}
	return w.Stream.Write(p)
}

func TestCloseDuringWrite(t *testing.T) {
	for _, abort := range []bool{false, true} {
		x, _ := testCodecs(t, Config{})
		a, b := pipePair()
		w := &observedWrite{a, make(chan struct{}, 1)}
		c := mustWrap(t, x, w, Zstd, nil, StreamLimits{})
		writes := make(chan error, 1)
		go func() { _, err := c.Write([]byte("data")); writes <- err }()
		<-w.entered
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		waitFor(t, "Close to start", c.(*stream).closed.Load)
		if abort {
			c.Cancel(errCancelled)
		} else {
			peer := mustWrap(t, x, b, Zstd, nil, StreamLimits{})
			got, err := io.ReadAll(peer)
			if string(got) != "data" || err != nil {
				t.Fatalf("peer: %q %v", got, err)
			}
		}
		if err := <-closed; (err != nil) != abort {
			t.Fatalf("Close: %v", err)
		}
		if err := <-writes; (err != nil) != abort {
			t.Fatalf("Write: %v", err)
		}
		if stats := x.Stats(); stats != (Stats{}) {
			t.Fatal(stats)
		}
	}
}

func TestCorruptionReleasesBothDirections(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	c := mustWrap(t, x, a, Zstd, []byte("oops"), StreamLimits{Idle: -1})
	go func() { _, _ = io.Copy(io.Discard, b) }()
	if _, err := c.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if stats := x.Stats(); stats != (Stats{}) {
		t.Fatal(stats)
	}
}
func TestNoneReplaysOwnedPrefix(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	prefix := []byte("abc")
	c := mustWrap(t, x, a, x.Choose(nil, nil), prefix, StreamLimits{})
	clear(prefix)
	go func() { _, _ = b.Write([]byte("def")); _ = b.CloseWrite() }()
	got, err := io.ReadAll(c)
	if string(got) != "abcdef" || err != nil {
		t.Fatalf("%q %v", got, err)
	}
}

// A reader that pauses while plaintext is available is left alone.
func TestPausedFrameReader(t *testing.T) {
	open := append(append([]byte{}, zstdMagic...), 0x00, windowDesc(16<<10))
	h := 5 << 3 // raw, not last
	open = append(open, byte(h), byte(h>>8), byte(h>>16), 'h', 'e', 'l', 'l', 'o')

	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	cb := mustWrap(t, x, b, Zstd, open, StreamLimits{})
	defer cb.Cancel(errCancelled)
	errc := make(chan error, 1)
	if _, err := io.ReadFull(cb, make([]byte, 2)); err != nil {
		t.Fatal(err)
	}
	for range 3 * stallGens {
		x.Sweep(nil)
	}
	if a.Cause() != nil {
		t.Fatal("a slow reader's stream was reset")
	}
	go func() { _, err := cb.Read(make([]byte, 8)); errc <- err }()
	// Consume any buffered plaintext, then start a fresh transport wait.
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	go func() { _, err := cb.Read(make([]byte, 1)); errc <- err }()
	waitFor(t, "fresh wait", func() bool { return cb.(*stream).waiting.Load() != 0 })
	cb.(*stream).stalled(1) // candidate from before the application paused
	x.Sweep(nil)
	if a.Cause() != nil {
		t.Fatal("fresh wait cancelled")
	}
	cb.Cancel(errCancelled)
	if err := <-errc; err == nil {
		t.Fatal("cancelled wait succeeded")
	}
	if s := x.Stats(); s.Receiving != 0 {
		t.Fatalf("%d streams left in the receive set", s.Receiving)
	}
}

type onceFailWriter struct {
	Stream
	bytes.Buffer
	calls int
}

func (w *onceFailWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls == 3 {
		return 0, errGone
	}
	return w.Buffer.Write(p)
}
func (w *onceFailWriter) Read(p []byte) (int, error) { return w.Stream.Read(p) }

type countedClose struct {
	Stream
	closes, fins int
}

func (w *countedClose) Close() error {
	w.closes++
	return w.Stream.Close()
}

func (w *countedClose) CloseWrite() error {
	w.fins++
	return w.Stream.CloseWrite()
}

func TestCloseOrderAfterWriteError(t *testing.T) {
	for _, halfFirst := range []bool{false, true} {
		a, _ := pipePair()
		w := &countedClose{Stream: &byteFailure{Stream: a}}
		c := mustWrap(t, tc, w, Snappy, nil, StreamLimits{})
		if _, err := c.Write([]byte("x")); !errors.Is(err, errGone) {
			t.Fatal(err)
		}
		wantFIN := 0
		if halfFirst {
			if err := c.CloseWrite(); !errors.Is(err, errGone) {
				t.Fatal(err)
			}
			wantFIN = 1
		}
		if err := c.Close(); !errors.Is(err, errGone) {
			t.Fatal(err)
		}
		if err := c.CloseWrite(); !errors.Is(err, errGone) {
			t.Fatal(err)
		}
		if w.closes != 1 || w.fins != wantFIN {
			t.Fatalf("half-close first %t: Close called %d times, CloseWrite %d", halfFirst, w.closes, w.fins)
		}
	}
}

func TestChunkWriteFailure(t *testing.T) {
	a, _ := pipePair()
	w := &onceFailWriter{Stream: a}
	c := mustWrap(t, tc, w, Snappy, nil, StreamLimits{})
	plain := payload(snappyBlock + 1)
	n, err := c.Write(plain)
	if n != snappyBlock || !errors.Is(err, errGone) {
		t.Fatalf("%d %v", n, err)
	}
	got, _, err := decode(t, Snappy, w.Bytes(), StreamLimits{})
	if err != nil || !bytes.Equal(got, plain[:n]) {
		t.Fatalf("prefix: %d %v", len(got), err)
	}
	if _, err = c.Write(plain[n:]); !errors.Is(err, errGone) || !errors.Is(c.CloseWrite(), errGone) || !errors.Is(c.Close(), errGone) || w.calls != 3 {
		t.Fatal("write failure forgotten")
	}
}

type terminalStream struct {
	Stream
	data []byte
}

func (s *terminalStream) Read(p []byte) (int, error) {
	if len(s.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, s.data)
	s.data = s.data[n:]
	if len(s.data) == 0 {
		return n, errGone
	}
	return n, nil
}
func TestTerminalTransportError(t *testing.T) {
	for _, alg := range tc.Algs() {
		frame := compressed(t, alg, []byte("content"), true)
		var skip []byte
		if alg == Snappy {
			skip = append(append([]byte{}, snappyID...), 128, 3, 0, 0, 1)
		} else {
			skip = []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1}
		}
		for _, data := range [][]byte{frame[:4], frame, skip} {
			a, b := pipePair()
			c := mustWrap(t, tc, &terminalStream{a, data}, alg, nil, StreamLimits{})
			_, err := io.ReadAll(c)
			if !errors.Is(err, errGone) || b.Cause() != nil {
				t.Fatalf("%v: %v cause %v", alg, err, b.Cause())
			}
		}
	}
}
func TestWindowBuckets(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, err := x.getDecoder(1025, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := x.getDecoder(1100, nil)
	if err != nil {
		t.Fatal(err)
	}
	if a.pool != b.pool {
		t.Fatal("adjacent limits did not share a bucket")
	}
	a.put()
	b.put()
	if got := x.recvWindow(StreamLimits{RecvWindow: 1 << 30}); got != maxDeclaredWindow {
		t.Fatal(got)
	}
}
func TestPerStreamIdle(t *testing.T) {
	x, _ := testCodecs(t, Config{Idle: time.Nanosecond})
	for _, idle := range []time.Duration{-1, time.Nanosecond} {
		a, b := pipePair()
		c := mustWrap(t, x, a, Zstd, nil, StreamLimits{Idle: idle})
		t.Cleanup(func() { c.Cancel(errCancelled) })
		go func() { _, _ = io.Copy(io.Discard, b) }()
		if _, err := c.Write([]byte("a")); err != nil {
			t.Fatal(err)
		}
	}
	x.Sweep(nil)
	if x.Stats().Open != 2 {
		t.Fatal("ended before one whole period")
	}
	x.Sweep(nil)
	if x.Stats().Open != 1 {
		t.Fatal("wrong open count")
	}
}

type probeDecoder struct {
	fakeDec
	more     int
	terminal error
	started  bool
}

func (d *probeDecoder) Read(p []byte) (int, error) {
	if !d.started {
		d.started = true
		p[0] = 'a'
		return 1, nil
	}
	if d.more == 1 {
		p[0] = 'b'
	}
	return d.more, d.terminal
}
func TestProbeTerminal(t *testing.T) {
	for _, fixture := range []struct {
		n   int
		err error
	}{{1, io.EOF}, {1, errFakeEngine}, {0, errFakeEngine}} {
		x, _ := testCodecs(t, Config{})
		a, b := pipePair()
		_ = a.CloseWrite()
		c := mustWrap(t, x, b, Zstd, nil, StreamLimits{}).(*stream)
		c.zf.in, c.zf.last = true, true
		c.dec = &zdec{ZstdDecoder: &probeDecoder{more: fixture.n, terminal: fixture.err}, pool: poolOf(&x.zdec, minWindow)}
		x.trackRecv(c)
		got, err := io.ReadAll(c)
		if len(got) != 1+fixture.n || (err == nil) != errors.Is(fixture.err, io.EOF) || (err != nil && !errors.Is(err, fixture.err)) || x.Stats() != (Stats{}) {
			t.Fatalf("probe %d %v: %q %v", fixture.n, fixture.err, got, err)
		}
	}
}

func TestRatioBoundary(t *testing.T) {
	const wire, ratio = 7, 3
	at := int64(ratioSlack + wire*ratio)
	if exceedsRatio(at, wire, ratio) || !exceedsRatio(at+1, wire, ratio) {
		t.Fatal("ratio rounding")
	}
}

type resetFailureEngine struct {
	fakeZstd
	resetsOnNil bool
	made        int
}
type resetFailureDecoder struct {
	fakeDec
	onNil bool
}

func (e *resetFailureEngine) NewDecoder(uint64) (ZstdDecoder, error) {
	e.made++
	return &resetFailureDecoder{onNil: e.resetsOnNil}, nil
}
func (d *resetFailureDecoder) Reset(r io.Reader) error {
	if (r == nil) == d.onNil {
		return errFakeEngine
	}
	return d.fakeDec.Reset(r)
}
func TestFailedResetDiscarded(t *testing.T) {
	for _, onNil := range []bool{false, true} {
		e := &resetFailureEngine{resetsOnNil: onNil}
		x, err := NewCodecs(Config{}, NewZstd(e))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			d, rerr := x.getDecoder(minWindow, bytes.NewReader(nil))
			if onNil {
				if rerr != nil {
					t.Fatal(rerr)
				}
				d.put()
			} else if !errors.Is(rerr, errFakeEngine) {
				t.Fatal(rerr)
			}
		}
		if e.made != 2 {
			t.Fatal("failed decoder reused")
		}
	}
}

func TestSweepDuringBackpressure(t *testing.T) {
	x, _ := testCodecs(t, Config{})
	a, b := pipePair()
	w := &observedWrite{a, make(chan struct{}, 1)}
	c := mustWrap(t, x, w, Zstd, nil, StreamLimits{})
	done := make(chan error, 1)
	go func() { _, err := c.Write([]byte("x")); done <- err }()
	<-w.entered
	var queued []func()
	spawn := func(f func()) { queued = append(queued, f) }
	for range 3 {
		x.Sweep(spawn)
	}
	if len(queued) != 1 {
		t.Fatalf("queued %d", len(queued))
	}
	if _, err := b.Read(make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	queued[0]()
	if x.Stats().Open != 1 {
		t.Fatal("frame ended immediately after write")
	}
	queued = nil
	for range 3 {
		x.Sweep(spawn)
	}
	if len(queued) != 1 {
		t.Fatal("missing idle end")
	}
	go func() { queued[0](); done <- nil }()
	<-w.entered
	x.Sweep(spawn)
	if len(queued) != 1 {
		t.Fatal("duplicate end while trailer blocked")
	}
	if _, err := b.Read(make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.Cancel(errCancelled)
}

func TestDirectWriteCount(t *testing.T) {
	for _, tcse := range []struct {
		alg            Alg
		win            int64
		accepted, want int
	}{
		{Snappy, 0, 11, 3}, {Zstd, 16, 12, 3}, {Zstd, 1024, 6 + 1027 + 10, 1024},
	} {
		a, _ := pipePair()
		w := &byteFailure{Stream: a, left: tcse.accepted}
		c := mustWrap(t, tc, w, tcse.alg, nil, StreamLimits{SendWindow: tcse.win}).(*stream)
		c.raw = true
		if tcse.alg == Snappy {
			w.left += len(snappyID)
		}
		size := 3
		if tcse.want == 1024 {
			size = 2048
		}
		if n, err := c.Write(make([]byte, size)); n != tcse.want || !errors.Is(err, errGone) {
			t.Errorf("%v: %d %v", tcse, n, err)
		}
	}
}

type byteFailure struct {
	Stream
	left int
}

func (w *byteFailure) Write(p []byte) (int, error) {
	if len(p) >= w.left {
		return w.left, errGone
	}
	w.left -= len(p)
	return len(p), nil
}

func TestOversizeSnappyHeader(t *testing.T) {
	d := snappyDec{x: tc, identified: true, src: bytes.NewReader([]byte{0, 255, 255, 255})}
	defer d.release()
	if err := d.next(); err == nil || d.buf != nil {
		t.Fatalf("oversize header borrowed buffer: %v", err)
	}
}

func TestIdlePeerWait(t *testing.T) {
	for _, tt := range []struct {
		name                    string
		streamIdle, processIdle time.Duration
		sweeps                  int // generations before cancellation is due
		reset                   bool
	}{
		{"default", 0, 0, 6, true},
		{"stream interval", 10 * time.Second, 0, 60, true},
		{"stream disabled", -1, 0, 61, false},
		{"process disabled", 10 * time.Second, -1, 61, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			x, _ := testCodecs(t, Config{Idle: tt.processIdle})
			a, b := pipePair()
			header := append(append([]byte{}, zstdMagic...), 0, windowDesc(minWindow))
			c := mustWrap(t, x, b, Zstd, header, StreamLimits{Idle: tt.streamIdle}).(*stream)
			defer c.Cancel(errCancelled)
			done := make(chan error, 1)
			go func() { _, err := c.Read(make([]byte, 1)); done <- err }()
			waitFor(t, "first block header", func() bool { return c.waiting.Load() != 0 })
			for range tt.sweeps {
				x.Sweep(nil)
			}
			if err := a.Cause(); err != nil {
				t.Fatalf("reset within %d sweeps: %v", tt.sweeps, err)
			}
			x.Sweep(nil)
			if tt.reset && !errors.Is(a.Cause(), ErrCorrupt) {
				t.Fatalf("stall after %d sweeps: %v", tt.sweeps+1, a.Cause())
			}
			if !tt.reset {
				if _, err := a.Write(zstdRawEnd); err != nil {
					t.Fatal(err)
				}
				if err := a.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			if err := <-done; err == nil || (!tt.reset && !errors.Is(err, io.EOF)) {
				t.Fatalf("read after %d sweeps: %v", tt.sweeps+1, err)
			}
			if stats := x.Stats(); stats != (Stats{}) {
				t.Fatalf("resources after frame: %+v", stats)
			}
		})
	}
}

func TestNoEncoderSlots(t *testing.T) {
	x, _ := testCodecs(t, Config{DisableEncoding: true, Streams: -1})
	p := runs(100 << 10)
	for _, alg := range x.Algs() {
		if raw := compressedOn(t, x, alg, p, true, StreamLimits{}); len(raw) < len(p) {
			t.Errorf("%v used an encoder", alg)
		}
		a, b := pipePair()
		cb := mustWrap(t, x, b, alg, nil, StreamLimits{})
		got, _, err := teststream.Decode(a, cb, compressed(t, alg, p, true))
		if err != nil || !bytes.Equal(got, p) {
			t.Errorf("%v decode: %d bytes, %v", alg, len(got), err)
		}
	}
}
