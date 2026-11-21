package conformance

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/djylb/compress"
)

// TestRoundTrip sends data both ways at once with half-close, small writes
// and an empty direction, for every algorithm; a large transfer checks
// flushing and windows.
func TestRoundTrip(t *testing.T) {
	for _, alg := range tc.Algs() {
		for _, n := range []int{0, 1, 70 << 10, 4 << 20} {
			ca, cb := pair(t, alg, compress.Limits{})
			up, down := payload(n), payload(n/3)
			errc := make(chan error, 2)
			send := func(s compress.Stream, p []byte) {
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

// TestBadInput: invalid, truncated, over-window and over-ratio input
// cancel the transport with a cause that wraps ErrCorrupt.
func TestBadInput(t *testing.T) {
	corrupt := func(what string, peer *pipeStream, err error) {
		t.Helper()
		if !errors.Is(err, compress.ErrCorrupt) || !errors.Is(peer.Cause(), compress.ErrCorrupt) {
			t.Errorf("%s: %v, cause %v", what, err, peer.Cause())
		}
	}
	p := payload(200 << 10)
	for _, alg := range tc.Algs() {
		full := compressed(t, alg, p, true)
		cases := map[string][]byte{
			"garbage": bytes.Repeat([]byte{0xff, 0x13, 0x00, 0x7e}, 64),
		}
		if alg == compress.Zstd { // a stream has at least one frame; frames end on idleness or CloseWrite
			cases["empty"] = nil
			cases["unended"] = compressed(t, alg, p, false)
		}
		cases["cut"] = full[:len(full)-len(full)/3]
		for name, raw := range cases {
			_, peer, err := decode(t, alg, raw, compress.Limits{})
			corrupt(alg.String()+" "+name, peer, err)
		}
	}
	// Ratio: 40 MiB of zeros compress far beyond 1 per input byte.
	zeros := make([]byte, 40<<20)
	for _, alg := range tc.Algs() {
		raw := compressed(t, alg, zeros, true)
		_, peer, err := decode(t, alg, raw, compress.Limits{MaxRatio: 1})
		corrupt(alg.String()+" ratio", peer, err)
		if got, _, err := decode(t, alg, raw, compress.Limits{MaxRatio: -1}); err != nil || len(got) != len(zeros) {
			t.Errorf("alg %v unlimited ratio: %d %v", alg, len(got), err)
		}
	}
	// Window: the encoder's 64 KiB window exceeds a 32 KiB limit.
	raw := compressed(t, compress.Zstd, payload(2<<20), true)
	if _, _, err := decode(t, compress.Zstd, raw, compress.Limits{RecvWindow: 32 << 10}); !errors.Is(err, compress.ErrCorrupt) {
		t.Errorf("zstd window: %v", err)
	}
}

// TestAdaptiveSkip: input incompressible in its first 64 KiB through the
// encoder is sent passthrough from then on; compressible input stays
// compressed; the libraries decode both.
func TestAdaptiveSkip(t *testing.T) {
	for _, alg := range tc.Algs() {
		zeros := make([]byte, 200<<10)
		for _, c := range []struct {
			name  string
			first []byte
			skip  bool
		}{
			{"random", randBytes(judgeBytes), true},
			{"random short", randBytes(judgeBytes - 1), false},
			{"text", bytes.Repeat([]byte("compressible "), judgeBytes/10), false},
		} {
			a, b := pipePair()
			ca := wrap(t, tc, a, alg, nil, compress.Limits{})
			out := make(chan []byte)
			go func() { r, _ := io.ReadAll(b); out <- r }()
			_, _ = ca.Write(c.first)
			_, _ = ca.Write(zeros)
			_ = ca.CloseWrite()
			raw := <-out
			if skipped := len(raw) > len(zeros); skipped != c.skip {
				t.Errorf("alg %v %s: %d bytes out, skipped %v", alg, c.name, len(raw), skipped)
			}
			if got := plainDecode(t, alg, raw); !bytes.Equal(got, append(append([]byte{}, c.first...), zeros...)) {
				t.Errorf("alg %v %s: decode differs", alg, c.name)
			}
		}
	}
}

// TestStreamCap: with Limits.Streams taken by open frames, a stream sends
// passthrough, which both a peer and the plain libraries decode; a freed
// slot is taken by the next write.
func TestStreamCap(t *testing.T) {
	for _, alg := range tc.Algs() {
		x := newCodecs(t)
		l := compress.Limits{Streams: 1}
		a1, b1 := pipePair()
		ca, cb := wrap(t, x, a1, alg, nil, l), wrap(t, x, b1, alg, nil, l)
		hold := make(chan struct{})
		if alg == compress.Snappy { // snappy holds the slot inside a Write only
			go func() { _, _ = ca.Write(payload(1 << 20)); close(hold) }()
			if _, err := io.ReadFull(cb, make([]byte, 10)); err != nil {
				t.Fatal(err)
			}
		} else {
			transfer(t, ca, cb, payload(1000)) // the frame stays open
		}
		if s := x.Stats(); s.Encoders != 1 || x.Available(l) {
			t.Fatalf("alg %v: %+v available %v", alg, s, x.Available(l))
		}
		if !x.Available(compress.Limits{Streams: -1}) || !x.Available(compress.Limits{}) {
			t.Fatal("unlimited / default must be available")
		}
		text := bytes.Repeat([]byte("compressible "), 20000)
		raw := compressedOn(t, x, alg, text, true, l) // over the cap: passthrough
		if len(raw) < len(text) {
			t.Fatalf("alg %v: over the cap compressed %d -> %d", alg, len(text), len(raw))
		}
		if got, _, err := decode(t, alg, raw, compress.Limits{}); err != nil || !bytes.Equal(got, text) {
			t.Fatalf("alg %v: passthrough decode: %v", alg, err)
		}
		if got := plainDecode(t, alg, raw); !bytes.Equal(got, text) {
			t.Fatalf("alg %v: library decode differs", alg)
		}
		ca.Cancel(errCancelled)
		cb.Cancel(errCancelled)
		if alg == compress.Snappy {
			<-hold
		}
		waitFor(t, "the slot", func() bool { return x.Stats().Encoders == 0 })
		if small := compressedOn(t, x, alg, text, true, l); len(small) >= len(text)/4 {
			t.Fatalf("alg %v: slot not returned (%d bytes)", alg, len(small))
		}
	}
	if raw := compressed(t, compress.Zstd, nil, true); len(raw) == 0 || len(plainDecode(t, compress.Zstd, raw)) != 0 {
		t.Fatal("empty zstd stream without a frame")
	}
}
