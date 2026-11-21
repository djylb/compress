package conformance

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"testing"

	"github.com/djylb/compress"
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
			t.Fatalf("%s: klauspost stream reader differs", name)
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
	g, err := io.ReadAll(s2.NewReader(bytes.NewReader(<-out), s2.ReaderMaxBlockSize(snappyBlock)))
	if err != nil || !bytes.Equal(g, p) {
		t.Fatalf("snappy s2 reader: %v", err)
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
// blocks, an empty frame, a skippable frame, klauspost's multi-frame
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
		t.Log("no zstd command: only the klauspost frames are checked")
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
		t.Fatalf("klauspost -> us: %v", err)
	}
}
