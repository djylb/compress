package zstd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	kz "github.com/klauspost/compress/zstd"
)

func randomPatchData(n int) []byte {
	data := make([]byte, n)
	gen := rand.NewChaCha8([32]byte{1})
	_, _ = gen.Read(data)
	return data
}

func TestPatchRoundTrip(t *testing.T) {
	large := randomPatchData((9 << 20) + 17)
	changed := bytes.Clone(large)
	copy(changed[100:], []byte("change near the start"))
	for _, tc := range []struct {
		name         string
		base, target []byte
	}{
		{"empty", []byte("base"), nil},
		{"empty-base", nil, []byte("short content")},
		{"short-target", large, large[:128]},
		{"similar", large, changed},
		{"unrelated", []byte("base"), large},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := EncodePatch(tc.base, tc.target)
			var h kz.Header
			if err := h.Decode(frame); err != nil {
				t.Fatal(err)
			}
			w, _ := patchWindow(len(tc.base), uint64(len(tc.target)))
			if !h.HasFCS || !h.HasCheckSum || h.DictionaryID != patchID(tc.base) ||
				h.FrameContentSize != uint64(len(tc.target)) || h.WindowSize != w {
				t.Fatalf("frame header = %+v", h)
			}
			if tc.name == "similar" && len(frame) >= len(tc.target)/8 {
				t.Fatalf("patch is %d bytes for %d similar bytes", len(frame), len(tc.target))
			}
			got, err := DecodePatch(bytes.NewReader(frame), tc.base, -1)
			if err != nil || !bytes.Equal(got, tc.target) {
				t.Fatalf("round trip = %d bytes, %v", len(got), err)
			}
		})
	}
}

func TestPatchInvalidFramesAndLimit(t *testing.T) {
	base, target := []byte("original"), []byte("updated data")
	frame := EncodePatch(base, target)
	decode := func(b []byte, limit int64) error {
		t.Helper()
		got, err := DecodePatch(bytes.NewReader(b), base, limit)
		if err != nil && got != nil {
			t.Fatalf("failed patch returned content: %v", err)
		}
		return err
	}
	if _, err := DecodePatch(bytes.NewReader(frame), []byte("wrong"), 0); !errors.Is(err, ErrPatchBase) {
		t.Fatalf("wrong base = %v", err)
	}
	if err := decode(frame, int64(len(target))); err != nil {
		t.Fatal(err)
	}
	if err := decode(frame, int64(len(target)-1)); !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("too small limit = %v", err)
	}
	if err := decode(frame, 0); err != nil {
		t.Fatal(err)
	}
	for i := range frame {
		if err := decode(frame[:i], 0); err == nil {
			t.Fatalf("accepted truncation at %d", i)
		}
	}
	for _, corrupt := range []func([]byte){
		func(b []byte) { b[0] ^= 1 },
		func(b []byte) { b[5] += 8 },
		func(b []byte) { b[patchHeaderSize] |= 6 },
		func(b []byte) { b[len(b)-1] ^= 1 },
	} {
		b := bytes.Clone(frame)
		corrupt(b)
		if err := decode(b, 0); err == nil {
			t.Fatalf("accepted corruption: %x", b)
		}
	}
	if err := decode(append(bytes.Clone(frame), frame...), -1); err == nil {
		t.Fatal("accepted a second frame")
	}
	b := bytes.Clone(frame)
	binary.LittleEndian.PutUint32(b[10:], DefaultFileLimit+1)
	if err := decode(b, 0); !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("default limit = %v", err)
	}
	if _, ok := patchWindow(kz.MaxWindowSize, 1); ok {
		t.Fatal("accepted a combined size beyond the codec limit")
	}
}

func TestPatchIndependentDecoder(t *testing.T) {
	bin, err := exec.LookPath("zstd")
	if err != nil {
		t.Skip("independent decoder unavailable")
	}
	base := randomPatchData(9 << 20)
	target := bytes.Clone(base)
	target[len(target)/2] ^= 1
	frame := EncodePatch(base, target)

	// The decoder's raw-dictionary mode expects ID zero. Strip only the
	// application dictionary ID; the independently decoded blocks are intact.
	frame = append(frame[:6], frame[10:]...)
	frame[4] &^= 3
	basePath := filepath.Join(t.TempDir(), "base")
	if writeErr := os.WriteFile(basePath, base, 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-q", "-d", "--stdout", "--patch-from="+basePath)
	cmd.Stdin = bytes.NewReader(frame)
	got, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, target) {
		t.Fatal("independent decoder produced different data")
	}
}
