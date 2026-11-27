package conformance

import (
	"io"
	"strconv"
	"testing"

	"github.com/djylb/compress"
)

// BenchmarkActiveZstdMemory samples retained heap while both directions hold codecs.
func BenchmarkActiveZstdMemory(t *testing.B) {
	for _, window := range []int64{64 << 10, 1 << 20} {
		t.Run(strconv.FormatInt(window, 10), func(t *testing.B) {
			for t.Loop() {
				func() {
					l := compress.StreamLimits{SendWindow: window}
					const n = 40
					x := newCodecs(t, compress.Config{})
					p := payload(4 << 20)
					keep := make([]ends, 0, n)
					defer func() { cancelAll(keep) }()
					h0 := heapNow()
					for range n {
						a, b := pipePair()
						ca, cb := wrap(t, x, a, compress.Zstd, nil, l), wrap(t, x, b, compress.Zstd, nil, compress.StreamLimits{})
						keep = append(keep, ends{ca, cb})
						go func() { _, _ = ca.Write(p) }()
						if _, err := io.ReadFull(cb, make([]byte, 1000)); err != nil {
							t.Fatal(err)
						}
					}
					per := (heapNow() - h0) / n
					if e := x.Stats().Encoders; e != n {
						t.Fatalf("encoders %d", e)
					}
					t.ReportMetric(float64(per), "heap-B/stream")
				}()
			}
		})
	}
}

func TestChurnReturnsResources(t *testing.T) {
	for _, alg := range tc.Algs() {
		x := newCodecs(t, compress.Config{})
		p := payload(96 << 10)
		run := func(n int) {
			for range n {
				a, b := pipePair()
				ca, cb := wrap(t, x, a, alg, nil, compress.StreamLimits{}), wrap(t, x, b, alg, nil, compress.StreamLimits{})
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
		run(streams)
		if stats := x.Stats(); stats != (compress.Stats{}) {
			t.Fatalf("alg %v: %+v", alg, stats)
		}
	}
}
