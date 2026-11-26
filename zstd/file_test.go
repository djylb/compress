package zstd

import (
	"bytes"
	"errors"
	"math"
	"testing"

	kz "github.com/klauspost/compress/zstd"
)

// A whole file round-trips; the decoder refuses content past its bound
// and a window past FileWindow whatever the sender declares.
func TestFile(t *testing.T) {
	c := bytes.Repeat([]byte("sample "), 1<<16)
	z := EncodeFile(c)
	if got, err := DecodeFile(bytes.NewReader(z), int64(len(c))); err != nil || !bytes.Equal(got, c) {
		t.Fatalf("round trip: %v", err)
	}
	if _, err := DecodeFile(bytes.NewReader(z), int64(len(c)-1)); !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("past the bound: %v", err)
	}
	if _, err := DecodeFile(bytes.NewReader(z[:len(z)-4]), int64(len(c))); err == nil {
		t.Fatal("truncated frame taken")
	}
	var big bytes.Buffer
	e, err := kz.NewWriter(&big, kz.WithWindowSize(4*FileWindow), kz.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = e.Write(bytes.Repeat([]byte("streamed past one block: no single-segment frame "), 1<<15))
	_ = e.Close()
	if _, err := DecodeFile(&big, 1<<30); !errors.Is(err, kz.ErrWindowSizeExceeded) {
		t.Fatalf("window past FileWindow: %v", err)
	}
}

// Empty and tiny files, and input that is not zstd at all.
func TestFileEdges(t *testing.T) {
	for _, n := range []int{0, 1, 1000} {
		c := bytes.Repeat([]byte{'x'}, n)
		got, err := DecodeFile(bytes.NewReader(EncodeFile(c)), int64(n))
		if err != nil || !bytes.Equal(got, c) {
			t.Fatalf("%d bytes: %v", n, err)
		}
		if n > 0 {
			if _, err := DecodeFile(bytes.NewReader(EncodeFile(c)), int64(n-1)); !errors.Is(err, ErrFileTooLarge) {
				t.Fatalf("%d bytes past the bound: %v", n, err)
			}
		}
	}
	if _, err := DecodeFile(bytes.NewReader([]byte("not zstd at all")), 100); err == nil {
		t.Fatal("garbage taken")
	}
}

func TestFileBounds(t *testing.T) {
	// Raw block containing one byte in a frame with a 64 KiB window.
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 0x30, 9, 0, 0, 'x'}
	for _, limit := range []int64{1, math.MaxInt64} {
		got, err := DecodeFile(bytes.NewReader(frame), limit)
		if string(got) != "x" || err != nil {
			t.Fatalf("limit %d: %q %v", limit, got, err)
		}
	}
	if _, err := DecodeFile(bytes.NewReader(frame), 0); !errors.Is(err, ErrFileTooLarge) {
		t.Fatal(err)
	}
	for _, wire := range [][]byte{nil, []byte("bad")} {
		if _, err := DecodeFile(bytes.NewReader(wire), math.MaxInt64); err == nil {
			t.Fatal("invalid input accepted")
		}
	}
	for _, plain := range [][]byte{nil, []byte("x")} {
		var h kz.Header
		if err := h.Decode(EncodeFile(plain)); err != nil || !h.HasFCS || h.FrameContentSize != uint64(len(plain)) || !h.HasCheckSum {
			t.Fatalf("header: %+v %v", h, err)
		}
	}
}
