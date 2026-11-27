package snappy

import (
	"bytes"
	"testing"

	"github.com/djylb/compress"
	"github.com/klauspost/compress/s2"
)

// The engine's blocks round trip and stay within MaxEncodedLen.
func TestEngine(t *testing.T) {
	var e Engine
	for _, src := range [][]byte{nil, []byte("x"), bytes.Repeat([]byte("snappy "), 9000), bytes.Repeat([]byte{7}, 64<<10)} {
		dst := make([]byte, e.MaxEncodedLen(len(src)))
		block := e.Encode(dst, src)
		if len(block) > e.MaxEncodedLen(len(src)) {
			t.Fatalf("%d bytes encode to %d, bound %d", len(src), len(block), e.MaxEncodedLen(len(src)))
		}
		n, err := e.DecodedLen(block)
		if err != nil || n != len(src) {
			t.Fatalf("DecodedLen = %d, %v", n, err)
		}
		got, err := e.Decode(make([]byte, n), block)
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("round trip of %d bytes: %v", len(src), err)
		}
	}
	if _, err := e.DecodedLen([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}); err == nil {
		t.Fatal("bad length taken")
	}
}

func TestAlgorithm(t *testing.T) {
	if a := Algorithm(); a.ID() != compress.Snappy {
		t.Fatalf("ID %v", a.ID())
	}
	if _, err := compress.NewCodecs(compress.Config{Low: true}, Algorithm()); err != nil {
		t.Fatal(err)
	}
}

// A copy with zero offset repeats the previous offset only in the extension.
func TestRejectRepeatOffset(t *testing.T) {
	for _, block := range [][]byte{
		{9, 0, 'x', 1, 1, 1, 0},
		{13, 0, 'x', 1, 1, 21, 0, 0},
	} {
		got, err := s2.Decode(nil, block)
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{'x'}, int(block[0]))) {
			t.Fatalf("invalid S2 fixture %x: %q, %v", block, got, err)
		}
		if _, err := (Engine{}).Decode(nil, block); err == nil {
			t.Fatalf("repeat offset accepted in %x", block)
		}
	}
}
