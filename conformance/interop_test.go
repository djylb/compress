package conformance

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"github.com/djylb/compress"
	filecodec "github.com/djylb/compress/zstd"
	"github.com/golang/snappy"
	"github.com/klauspost/compress/s2"
	kz "github.com/klauspost/compress/zstd"
)

// TestInterop: the libraries' stream readers, and the zstd command when
// installed (with a 128 KiB memory limit), decode what is sent, compressed
// and passthrough, across idle frame ends.
func TestInterop(t *testing.T) {
	// Half-compressible text and incompressible bytes (a direction that
	// turned passthrough after the adaptive skip's judgement).
	for name, p := range map[string][]byte{"mixed": payload(1 << 20), "random": randBytes(1 << 20)} {
		x := newCodecs(t)
		a, b := pipePair()
		ca := wrap(t, x, a, compress.Zstd, nil, compress.Limits{})
		out := make(chan []byte)
		go func() { r, _ := io.ReadAll(b); out <- r }()
		for i := 0; i < len(p); i += 7000 {
			_, _ = ca.Write(p[i:min(i+7000, len(p))])
			if i%70000 == 0 {
				x.Sweep(nil, compress.Limits{})
				x.Sweep(nil, compress.Limits{})
				x.Sweep(nil, compress.Limits{}) // ends the frame: the next write opens another
			}
		}
		_ = ca.CloseWrite()
		w := <-out
		if got := plainDecode(t, compress.Zstd, w); !bytes.Equal(got, p) {
			t.Fatalf("%s: reference zstd stream reader differs", name)
		}
		if _, err := exec.LookPath("zstd"); err == nil {
			f := t.TempDir() + "/x.zst"
			if err := os.WriteFile(f, w, 0o600); err != nil {
				t.Fatal(err)
			}
			o, err := exec.CommandContext(t.Context(), "zstd", "-dc", "--memory=128KB", f).Output()
			if err != nil || !bytes.Equal(o, p) {
				t.Fatalf("%s: zstd command: %v", name, err)
			}
		}
	}
	// Snappy: compressed chunks first, passthrough ones after the judgement.
	p := append(payload(100), randBytes(1<<20)...)
	a, b := pipePair()
	ca := wrap(t, tc, a, compress.Snappy, nil, compress.Limits{})
	out := make(chan []byte)
	go func() { r, _ := io.ReadAll(b); out <- r }()
	_, _ = ca.Write(p[:100])
	_, _ = ca.Write(p[100:])
	_ = ca.CloseWrite()
	g, err := io.ReadAll(snappy.NewReader(bytes.NewReader(<-out)))
	if err != nil || !bytes.Equal(g, p) {
		t.Fatalf("snappy reader: %v", err)
	}
}

// zcli runs the zstd command on in.
func zcli(t *testing.T, in []byte, args ...string) []byte {
	t.Helper()
	c := exec.CommandContext(t.Context(), "zstd", append([]string{"-c", "-q"}, args...)...)
	c.Stdin = bytes.NewReader(in)
	o, err := c.Output()
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// TestInteropFromOthers: frames other encoders make are read: the zstd
// command's single-segment frames with content size and checksum, raw
// blocks, an empty frame, a skippable frame, the reference encoder's multi-frame
// streams; a window above the declaration is refused.
func TestInteropFromOthers(t *testing.T) {
	p, r := payload(300<<10), randBytes(50<<10)
	recv := func(w []byte, l compress.Limits) ([]byte, error) {
		a, b := pipePair()
		cb := wrap(t, newCodecs(t), b, compress.Zstd, nil, l)
		go func() { _, _ = a.Write(w); _ = a.CloseWrite() }()
		return io.ReadAll(cb)
	}
	if _, err := exec.LookPath("zstd"); err == nil {
		skip := []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3}
		w := make([]byte, 0, 3*len(p))
		w = append(w, zcli(t, p, "--content-size", "--check")...)
		w = append(w, skip...)
		w = append(w, zcli(t, r, "--no-check", "--zstd=wlog=16", "-19")...)
		w = append(w, zcli(t, []byte{}, "--content-size")...)
		w = append(w, zcli(t, p, "--content-size", "--check")...)
		want := append(append(append([]byte{}, p...), r...), p...)
		if got, err := recv(w, compress.Limits{RecvWindow: 8 << 20}); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("zstd command -> us: %v %d/%d", err, len(got), len(want))
		}
		if _, err := recv(zcli(t, p, "--zstd=wlog=17"), compress.Limits{RecvWindow: 64 << 10}); err == nil {
			t.Fatal("a 128 KiB window passed a 64 KiB declaration")
		}
	} else {
		t.Log("no zstd command: only frames from the reference encoder are checked")
	}
	var buf bytes.Buffer
	e, _ := kz.NewWriter(&buf, kz.WithWindowSize(64<<10))
	_, _ = e.Write(p[:100000])
	_ = e.Flush()
	_, _ = e.Write(r)
	_ = e.Flush()
	_ = e.Close()
	e.Reset(&buf)
	_, _ = e.Write(p)
	_ = e.Close()
	want := append(append(append([]byte{}, p[:100000]...), r...), p...)
	if got, err := recv(buf.Bytes(), compress.Limits{RecvWindow: 64 << 10}); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("reference encoder -> stream decoder: %v", err)
	}
}

func TestSnappyExternalWriter(t *testing.T) {
	p := payload(100000)
	var buf bytes.Buffer
	w := snappy.NewBufferedWriter(&buf)
	if _, err := w.Write(p); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, _, err := decode(t, compress.Snappy, buf.Bytes(), compress.Limits{})
	if err != nil || !bytes.Equal(got, p) {
		t.Fatalf("external writer: %v", err)
	}
}

func TestFrameBoundaries(t *testing.T) {
	id := []byte{255, 6, 0, 0, 's', 'N', 'a', 'P', 'p', 'Y'}
	if empty := compressed(t, compress.Snappy, nil, true); !bytes.Equal(empty, id) {
		t.Fatalf("empty stream: %x", empty)
	}
	for _, wire := range [][]byte{nil, id, append(append([]byte{}, id...), id...), {128, 0, 0, 0}} {
		_, external := io.ReadAll(snappy.NewReader(bytes.NewReader(wire)))
		_, _, err := decode(t, compress.Snappy, wire, compress.Limits{})
		if (err == nil) != (external == nil) {
			t.Fatalf("identifier %x: local %v external %v", wire, err, external)
		}
	}
	skip := []byte{0x50, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 42}
	want := plainDecode(t, compress.Zstd, skip)
	got, _, err := decode(t, compress.Zstd, skip, compress.Limits{})
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("skippable frame: %q %v", got, err)
	}
}

func TestLongSnappyLiterals(t *testing.T) {
	for _, n := range []int{1024, 65536} {
		plain := bytes.Repeat([]byte{'a'}, n)
		block := binary.AppendUvarint(nil, uint64(n))
		// Join independently encoded one-byte literals under a single length.
		literal := s2.EncodeSnappy(nil, plain[:1])[1:]
		for range plain {
			block = append(block, literal...)
		}
		independent, err := s2.Decode(nil, block)
		if err != nil || !bytes.Equal(independent, plain) {
			t.Fatalf("block: %v", err)
		}
		sum := crc32.Checksum(plain, crc32.MakeTable(crc32.Castagnoli))
		length := 4 + len(block)
		wire := []byte{255, 6, 0, 0, 's', 'N', 'a', 'P', 'p', 'Y', 0, byte(length), byte(length >> 8), byte(length >> 16)}
		wire = binary.LittleEndian.AppendUint32(wire, (sum>>15|sum<<17)+0xa282ead8)
		got, _, err := decode(t, compress.Snappy, append(wire, block...), compress.Limits{})
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("%d literals: %v", n, err)
		}
	}
}

// TestFileFrameInterop checks frame count, content size and checksum with
// an independent decoder when the host provides the standard zstd binding.
func TestFileFrameInterop(t *testing.T) {
	var python string
	for _, name := range []string{"python", "python3"} {
		path, err := exec.LookPath(name)
		if err == nil && exec.CommandContext(t.Context(), path, "-c", "from compression import zstd").Run() == nil {
			python = path
			break
		}
	}
	const inspect = `from compression import zstd
import sys
wire = sys.stdin.buffer.read()
assert zstd.get_frame_size(wire) == len(wire)
assert wire[4] & 4
plain = zstd.decompress(wire)
assert zstd.get_frame_info(wire).decompressed_size == len(plain)
sys.stdout.buffer.write(plain)
`
	for _, plain := range [][]byte{nil, []byte("abc"), payload(1000), payload(filecodec.FileWindow + 1)} {
		wire := filecodec.EncodeFile(plain)
		var h kz.Header
		if err := h.Decode(wire); err != nil || !h.HasFCS || h.FrameContentSize != uint64(len(plain)) ||
			h.WindowSize > filecodec.FileWindow || (h.SingleSegment && h.FrameContentSize > filecodec.FileWindow) {
			t.Fatalf("header for %d bytes: %+v %v", len(plain), h, err)
		}
		t.Run("python/"+strconv.Itoa(len(plain)), func(t *testing.T) {
			if python == "" {
				t.Skip("no standard zstd binding")
			}
			cmd := exec.CommandContext(t.Context(), python, "-c", inspect)
			cmd.Stdin = bytes.NewReader(wire)
			got, err := cmd.Output()
			if err != nil || !bytes.Equal(got, plain) {
				t.Fatalf("file with %d bytes: decoded %d bytes, error %v", len(plain), len(got), err)
			}
		})
	}
}
