package conformance

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/djylb/compress"
	kz "github.com/klauspost/compress/zstd"
)

func jsonish(n int) []byte {
	var b bytes.Buffer
	for i := 0; b.Len() < n; i++ {
		fmt.Fprintf(&b, `{"id":%d,"user":"user%d","status":"active","items":[1,2,3],"ts":%d}`+"\n", i, i%97, 1700000000+i*13)
	}
	return b.Bytes()[:n]
}

// sendAll writes data in pieces of ws on a fresh stream and returns the
// wire size and the time the writes took.
func sendAll(t *testing.T, alg compress.Alg, data []byte, ws int) (int, time.Duration) {
	t.Helper()
	a, b := pipePair()
	ca := wrap(t, tc, a, alg, nil, compress.Limits{})
	cnt := make(chan int)
	go func() { r, _ := io.ReadAll(b); cnt <- len(r) }()
	t0 := time.Now()
	for i := 0; i < len(data); i += ws {
		_, _ = ca.Write(data[i:min(i+ws, len(data))])
	}
	el := time.Since(t0)
	_ = ca.CloseWrite()
	return <-cnt, el
}

// streamingFlush is the reference: one streaming encoder, a Flush per
// write (the frame never ends).
func streamingFlush(data []byte, ws int) (int, time.Duration) {
	var o bytes.Buffer
	e, _ := kz.NewWriter(&o, kz.WithEncoderConcurrency(1), kz.WithWindowSize(64<<10),
		kz.WithLowerEncoderMem(true), kz.WithEncoderLevel(kz.SpeedFastest), kz.WithEncoderCRC(false))
	t0 := time.Now()
	for i := 0; i < len(data); i += ws {
		_, _ = e.Write(data[i:min(i+ws, len(data))])
		_ = e.Flush()
	}
	el := time.Since(t0)
	_ = e.Close()
	return o.Len(), el
}

// TestSmallWriteOverhead: with the frame open across flushes, small writes
// (256 B JSON, 80 B HTTP, 1 B) cost what streaming + Flush costs, and
// passthrough (incompressible input, once the adaptive skip has judged it)
// costs about 3 bytes per block.
func TestSmallWriteOverhead(t *testing.T) {
	scale := 1 // the race detector slows the 1-byte writes down by a lot
	if raceOn {
		scale = 4
	}
	jsonData := jsonish(1 << 20 / scale)
	line := []byte("GET /index.html HTTP/1.1\r\nHost: example.com\r\nAccept: */*\r\nUser-Agent: curl/8\r\n\r\n")[:80]
	httpData := bytes.Repeat(line, 5000/scale)
	ones := bytes.Repeat([]byte{'a'}, 100000/scale)
	for _, c := range []struct {
		name string
		data []byte
		ws   int
	}{{"json 256B", jsonData, 256}, {"http 80B", httpData, 80}, {"1B", ones, 1}} {
		got, el := sendAll(t, compress.Zstd, c.data, c.ws)
		ref, refEl := streamingFlush(c.data, c.ws)
		t.Logf("zstd %s: %d -> %d (%.3f), streaming+flush %d (%.3f); %v vs %v", c.name, len(c.data), got,
			float64(got)/float64(len(c.data)), ref, float64(ref)/float64(len(c.data)), el, refEl)
		if got > ref+ref/20+64 {
			t.Errorf("zstd %s: %d bytes, streaming+flush %d", c.name, got, ref)
		}
		sn, _ := sendAll(t, compress.Snappy, c.data, c.ws)
		t.Logf("snappy %s: %d -> %d (%.3f)", c.name, len(c.data), sn, float64(sn)/float64(len(c.data)))
	}
	// Passthrough: the marginal cost of a write of random bytes beyond the
	// judged first 64 KiB, which is every write of a direction that is
	// not compressing.
	for _, ws := range []int{1, 80, 256} {
		small, large := randBytes(judgeBytes+(32<<10)), randBytes(judgeBytes+(64<<10))
		a, _ := sendAll(t, compress.Zstd, small, ws)
		b, _ := sendAll(t, compress.Zstd, large, ws)
		writes := (len(large)+ws-1)/ws - (len(small)+ws-1)/ws
		if per := float64(b-a-(len(large)-len(small))) / float64(writes); per > 3.1 {
			t.Errorf("zstd passthrough %dB writes: %.2f bytes per write", ws, per)
		}
	}
}

// sink is a stream whose writes go to a buffer (no peer hand-off), for
// CPU comparisons.
type sink struct {
	compress.Stream
	buf bytes.Buffer
}

func (s *sink) Write(p []byte) (int, error) { return s.buf.Write(p) }
func (s *sink) CloseWrite() error           { return nil }

// TestSmallWriteCPU logs the encoding time of small writes next to
// streaming + Flush, both into memory (the reference has no stream
// wrapper; the gap is the wrapper's per-write work).
func TestSmallWriteCPU(t *testing.T) {
	if raceOn {
		t.Skip("timings under the race detector tell nothing")
	}
	data := jsonish(4 << 20)
	for _, ws := range []int{1, 80, 256, 4096} {
		d := data[:min(len(data), ws*20000)]
		s := &sink{}
		c := wrap(t, tc, s, compress.Zstd, nil, compress.Limits{})
		t0 := time.Now()
		for i := 0; i < len(d); i += ws {
			_, _ = c.Write(d[i:min(i+ws, len(d))])
		}
		el := time.Since(t0)
		_ = c.CloseWrite()
		ref, refEl := streamingFlush(d, ws)
		t.Logf("%5d B writes: %d -> %d in %v; streaming+flush %d in %v (%.2f×)", ws, len(d), s.buf.Len(), el, ref, refEl, float64(el)/float64(refEl))
	}
}
