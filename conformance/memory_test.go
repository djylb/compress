package conformance

import (
	"io"
	"testing"

	"github.com/djylb/compress"
)

// TestActiveZstdMemory: a zstd stream caught mid-transfer (encoder held by
// a blocked Write, decoder mid-frame) costs what a 64 KiB window costs,
// well below a 1 MiB window.
func TestActiveZstdMemory(t *testing.T) {
	measure := func(l compress.Limits) int64 {
		const n = 40
		x := newCodecs(t)
		p := payload(4 << 20)
		keep := make([]ends, 0, n)
		h0 := heapNow()
		for range n {
			a, b := pipePair()
			ca, cb := wrap(t, x, a, compress.Zstd, nil, l), wrap(t, x, b, compress.Zstd, nil, compress.Limits{})
			go func() { _, _ = ca.Write(p) }()
			if _, err := io.ReadFull(cb, make([]byte, 1000)); err != nil {
				t.Fatal(err)
			}
			keep = append(keep, ends{ca, cb})
		}
		per := (heapNow() - h0) / n
		if e := x.Stats().Encoders; e != n {
			t.Fatalf("encoders %d", e)
		}
		cancelAll(keep)
		return per
	}
	small, big := measure(compress.Limits{}), measure(compress.Limits{SendWindow: 1 << 20})
	t.Logf("active zstd stream: %d KiB at 64 KiB window, %d KiB at 1 MiB", small>>10, big>>10)
	if small > 2<<20 || small*3 > big*2 {
		t.Fatalf("active zstd stream %d B (1 MiB window %d B)", small, big)
	}
}

// TestChurnReusesPools: 1000 streams opened, used and closed in turn reuse
// pooled codecs (each stream takes at least two zstd codecs; a pool
// refills only after GCs empty it) and memory does not grow with the
// count.
func TestChurnReusesPools(t *testing.T) {
	for _, alg := range tc.Algs() {
		x, eng := newCounting(t)
		p := payload(96 << 10)
		run := func(n int) {
			for range n {
				a, b := pipePair()
				ca, cb := wrap(t, x, a, alg, nil, compress.Limits{}), wrap(t, x, b, alg, nil, compress.Limits{})
				transfer(t, ca, cb, p)
				transfer(t, cb, ca, p[:1000])
				go func() { _ = ca.CloseWrite() }()
				if _, err := io.ReadAll(cb); err != nil {
					t.Fatal(err)
				}
				go func() { _ = cb.CloseWrite() }()
				if _, err := io.ReadAll(ca); err != nil {
					t.Fatal(err)
				}
				_ = cb.Close()
				_ = ca.Close()
			}
		}
		streams := 1000
		if raceOn {
			streams = 300
		}
		run(10)
		n0, h0 := eng.made.Load(), heapNow()
		run(streams)
		grew, made := heapNow()-h0, eng.made.Load()-n0
		t.Logf("alg %v: %d streams: heap %+d KiB, %d new zstd codecs", alg, streams, grew>>10, made)
		if s := x.Stats(); grew > 1<<20 || made > 500 && !raceOn || s.Encoders != 0 || s.Open != 0 {
			t.Fatalf("alg %v: heap grew %d B, %d new codecs, %+v", alg, grew, made, s)
		}
	}
}
