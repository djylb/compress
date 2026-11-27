package zstd

import (
	"bytes"
	"io"
	"testing"

	"github.com/djylb/compress"
)

// observedBuffer also exposes the buffer's bytes to decoders that recognize it.
type observedBuffer struct {
	*bytes.Buffer
	inspected bool
}

func (b *observedBuffer) Bytes() []byte {
	b.inspected = true
	return b.Buffer.Bytes()
}

// The engine's encoder writes frames its decoder reads, and the decoder
// refuses a window above its bound.
func TestEngine(t *testing.T) {
	var e Engine
	data := bytes.Repeat([]byte("engine "), 1<<14)
	enc, err := e.NewEncoder(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	enc.Reset(&wire)
	if _, err := enc.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	frame := wire.Bytes()
	read := func(maxWindow uint64) ([]byte, error) {
		dec, err := e.NewDecoder(maxWindow)
		if err != nil {
			t.Fatal(err)
		}
		input := &observedBuffer{Buffer: bytes.NewBuffer(frame)}
		if err := dec.Reset(input); err != nil {
			return nil, err
		}
		if input.inspected || input.Len() != len(frame) {
			t.Fatal("Reset read the buffered input before Read")
		}
		return io.ReadAll(dec)
	}
	if got, err := read(64 << 10); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("round trip: %v", err)
	}
	if _, err := read(32 << 10); err == nil {
		t.Fatal("a 64 KiB window passed a 32 KiB bound")
	}
	// A pooled encoder starts a new frame after Reset.
	enc.Reset(&wire)
	wire.Reset()
	_, _ = enc.Write(data[:10])
	_ = enc.Close()
	frame = wire.Bytes()
	if got, err := read(64 << 10); err != nil || !bytes.Equal(got, data[:10]) {
		t.Fatalf("second frame: %v", err)
	}
}

func TestAlgorithm(t *testing.T) {
	if a := Algorithm(); a.ID() != compress.Zstd {
		t.Fatalf("ID %v", a.ID())
	}
	if _, err := compress.NewCodecs(compress.Config{}, Algorithm()); err != nil {
		t.Fatal(err)
	}
	if _, err := (Engine{}).NewEncoder(3); err == nil {
		t.Fatal("a window of 3 bytes was taken")
	}
}
