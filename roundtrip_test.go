package compress

import (
	"bytes"
	"io"
	"slices"
	"testing"
)

// A serial transport keeps scheduling out of the framing and release checks.
type bufferStream struct{ bytes.Buffer }

func (*bufferStream) Close() error      { return nil }
func (*bufferStream) CloseWrite() error { return nil }
func (*bufferStream) Cancel(error)      {}

func FuzzRoundTripAndRelease(f *testing.F) {
	f.Add([]byte("stream data"), false, uint8(0), uint8(1))
	f.Add(runs(1025), true, uint8(16), uint8(7))
	f.Add(runs(2049), false, uint8(10), uint8(70))
	f.Add([]byte{}, true, uint8(0), uint8(0))
	f.Fuzz(func(t *testing.T, plain []byte, snappy bool, exponent, split uint8) {
		if len(plain) > 4096 {
			plain = plain[:4096]
		}
		alg := Zstd
		if snappy {
			alg = Snappy
		}
		window := int64(1) << (exponent % 17)
		x, _ := testCodecs(t, Config{})
		var wire bufferStream
		writer := mustWrap(t, x, &wire, alg, nil, StreamLimits{SendWindow: window})
		for part := range slices.Chunk(plain, 1+int(split)*17) {
			if n, err := writer.Write(part); err != nil || n != len(part) {
				t.Fatalf("write: %d/%d %v", n, len(part), err)
			}
		}
		if err := writer.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		reader := mustWrap(t, x, &wire, alg, nil, StreamLimits{RecvWindow: window})
		got, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(plain, got) {
			t.Fatal("round trip differs")
		}
		if stats := x.Stats(); stats != (Stats{}) {
			t.Fatalf("retained resources: %+v", stats)
		}
	})
}

func BenchmarkStreamWrites(b *testing.B) {
	for _, alg := range tc.Algs() {
		b.Run(alg.String(), func(b *testing.B) {
			x, _ := testCodecs(b, Config{})
			p := bytes.Repeat([]byte("ordinary payload "), 128)
			var wire bufferStream
			b.ReportAllocs()
			b.SetBytes(int64(len(p)))
			for b.Loop() {
				wire.Reset()
				w := mustWrap(b, x, &wire, alg, nil, StreamLimits{})
				if _, err := w.Write(p); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
