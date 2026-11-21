package compress

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults of the limits. A Limits field of zero takes the default and a
// negative one means unlimited.
const (
	DefaultMaxWindow    = 8 << 20 // bounds the declared receive window
	DefaultMaxWindowLow = 64 << 10
	DefaultMaxRatio     = 4096 // output beyond 16 MiB + input × ratio is an error
	DefaultSendWindow   = 64 << 10
	DefaultStreams      = 256 // frames holding an encoder
	DefaultStreamsLow   = 32
	DefaultIdle         = time.Second // without writes before a frame ends
)

const (
	ratioSlack        = 16 << 20
	maxDeclaredWindow = 1 << 29 // zstd's largest window, for "unlimited"
	minSweepPeriod    = 50 * time.Millisecond
	idleOffRecheck    = 5 * time.Second
	// stallGens: a received frame with no new block for this many sweep
	// generations (3 × the idle time) resets its stream: an honest sender
	// ends an idle frame within 1.5 × the idle time.
	stallGens = 6
	// stallOff bounds an open received frame without new blocks when
	// frames are not ended on idleness.
	stallOff = 300 * time.Second
)

// Limits are the limits of a stream and the windows of its session. A zero
// field takes its default, a negative one is unlimited.
type Limits struct {
	MaxWindow  int64         // bounds the declared receive window; DefaultMaxWindow
	MaxRatio   int64         // output beyond 16 MiB + input × MaxRatio is an error; DefaultMaxRatio
	SendWindow int64         // zstd window sent; DefaultSendWindow, unlimited = the peer's declaration (8 MiB without one)
	Streams    int64         // frames holding an encoder; DefaultStreams, DefaultStreamsLow in the low-memory mode
	Idle       time.Duration // no writes for this long ends a zstd frame; DefaultIdle, unlimited = never
	// PeerWindow is the receive window the peer declared, bounding every
	// frame sent; 0 = none declared.
	PeerWindow uint64
	// RecvWindow is the window this end declared: the hard limit of frames
	// received; 0 = what Codecs.DeclaredWindow gives.
	RecvWindow uint64
}

// value resolves a limit against its default: the limit and whether it is
// limited at all (false for unlimited).
func value(v, def int64) (int64, bool) {
	switch {
	case v == 0:
		return def, true
	case v < 0:
		return 0, false
	}
	return v, true
}

// ErrUnsupported is returned by Wrap for an algorithm that is not
// registered.
var ErrUnsupported = errors.New("compress: unsupported algorithm")

// Codecs is the compression state of a process: the codec and buffer
// pools, the number of encoders in use (Limits.Streams), the open zstd
// frames the idle sweeper watches and the low-memory mode. Make one with
// NewCodecs per process and share it between all streams; the zero value
// is not usable.
//
// A zstd frame stays open while its stream is active, each flush ending a
// block; after the idle time without writes the sweeper (Sweep) ends the
// frame and returns the encoder to the pool, and the receiver returns its
// decoder at the frame end. Idle streams so hold no codec memory. At most
// Limits.Streams frames hold an encoder at once; the others, and a
// direction whose first 64 KiB through the encoder do not compress, send
// passthrough frames (stored blocks).
type Codecs struct {
	zenc     sync.Map // window uint64 → *sync.Pool of ZstdEncoder
	zdec     sync.Map // max window uint64 → *sync.Pool of *zdec
	bufs     sync.Pool
	open     map[*stream]struct{} // streams with an open zstd frame they send (mu)
	recv     map[*stream]struct{} // streams inside a zstd frame they receive (mu)
	zstd     ZstdEngine
	snappy   SnappyEngine
	algs     []Alg // in the order registered
	mu       sync.Mutex
	encoders atomic.Int64
	lent     atomic.Int64  // buffers out of bufs (a stream's codec memory besides the encoders)
	gen      atomic.Uint64 // sweep generation
	bufSize  int
	low      bool // fixed for the process
}

// NewCodecs returns the state for a process with the given algorithms, in
// order of preference. low is the low-memory mode (see LowMemory): the
// lean algorithms first, the small Streams default, a 64 KiB declared
// window.
func NewCodecs(low bool, algs ...Algorithm) (*Codecs, error) {
	c := &Codecs{open: map[*stream]struct{}{}, recv: map[*stream]struct{}{}, low: low}
	for _, a := range algs {
		if slices.Contains(c.algs, a.id) {
			return nil, fmt.Errorf("compress: algorithm %v registered twice", a.id)
		}
		switch {
		case a.id == Zstd && a.zstd != nil:
			c.zstd = a.zstd
		case a.id == Snappy && a.snappy != nil:
			c.snappy = a.snappy
		default:
			return nil, errors.New("compress: algorithm without an engine")
		}
		c.algs = append(c.algs, a.id)
	}
	if low {
		// Lean algorithms first, each group in the registered order.
		c.algs = slices.SortedStableFunc(slices.Values(c.algs), func(a, b Alg) int { return leanRank(a) - leanRank(b) })
	}
	c.bufSize = snappyBlock + 8 + snappyBlock
	if c.snappy != nil {
		c.bufSize = snappyBlock + 8 + c.snappy.MaxEncodedLen(snappyBlock)
	}
	c.bufs.New = func() any { b := make([]byte, c.bufSize); return &b }
	return c, nil
}

func leanRank(a Alg) int {
	if a == Snappy {
		return 0
	}
	return 1
}

// Low reports the low-memory mode, decided once when the process starts.
func (x *Codecs) Low() bool { return x.low }

// Low-memory mode.
const (
	// LowMemoryTotal: below this total memory a process should be in the
	// low-memory mode: a hundred zstd streams already take a large share.
	LowMemoryTotal = 1 << 30
	// MemLimitPercent of the total memory is the soft memory limit
	// suggested in the low-memory mode.
	MemLimitPercent = 50
)

// LowMemory reports whether a machine with total usable memory (0 =
// unknown) is below LowMemoryTotal.
func LowMemory(total uint64) bool { return total > 0 && total < LowMemoryTotal }

// MemLimit is the Go soft memory limit suggested for a machine with total
// memory in the low-memory mode: MemLimitPercent of it (0 when unknown).
func MemLimit(total uint64) int64 { return int64(total * MemLimitPercent / 100) }

// Algs are the algorithms this process can decompress in order of
// preference (the order registered, the lean ones first in the low-memory
// mode), for the peer's offer. The slice is fresh.
func (x *Codecs) Algs() []Alg { return slices.Clone(x.algs) }

// Supported reports whether alg is registered.
func (x *Codecs) Supported(alg Alg) bool { return slices.Contains(x.algs, alg) }

// Choose picks the algorithm of a stream to a peer that offered peer (in
// its order of preference): the first of want (the caller's configured
// algorithms) both sides support; with want empty the first lean
// algorithm of the peer's offer in the low-memory mode, else the peer's
// first supported one; None when nothing is common.
func (x *Codecs) Choose(want, peer []Alg) Alg {
	if len(want) == 0 {
		if x.low {
			for _, a := range x.algs {
				if leanRank(a) == 0 && slices.Contains(peer, a) {
					return a
				}
			}
		}
		for _, a := range peer {
			if x.Supported(a) {
				return a
			}
		}
		return None
	}
	for _, a := range want {
		if x.Supported(a) && slices.Contains(peer, a) {
			return a
		}
	}
	return None
}

// Common is the intersection of several offers (sessions of one instance
// normally agree), in the order of the first.
func Common(lists ...[]Alg) []Alg {
	if len(lists) == 0 {
		return nil
	}
	out := slices.Clone(lists[0])
	for _, l := range lists[1:] {
		out = slices.DeleteFunc(out, func(a Alg) bool { return !slices.Contains(l, a) })
	}
	return out
}

func (x *Codecs) streams(l Limits) (int64, bool) {
	if x.low {
		return value(l.Streams, DefaultStreamsLow)
	}
	return value(l.Streams, DefaultStreams)
}

// Available reports whether a new stream may take an encoder now: a caller
// that finds none negotiates no compression.
func (x *Codecs) Available(l Limits) bool {
	n, ok := x.streams(l)
	return !ok || x.encoders.Load() < n
}

// Stats is a snapshot of the process's codec state.
type Stats struct {
	Encoders  int64 // encoders in use
	Open      int   // open zstd frames being sent
	Receiving int   // streams holding a decoder
	Buffers   int64 // buffers out of the pool
}

// Stats returns the codec state now.
func (x *Codecs) Stats() Stats {
	x.mu.Lock()
	open, recv := len(x.open), len(x.recv)
	x.mu.Unlock()
	return Stats{Encoders: x.encoders.Load(), Open: open, Receiving: recv, Buffers: x.lent.Load()}
}

func (x *Codecs) acquire(l Limits) bool {
	n, ok := x.streams(l)
	for {
		c := x.encoders.Load()
		if ok && c >= n {
			return false
		}
		if x.encoders.CompareAndSwap(c, c+1) {
			return true
		}
	}
}

func (x *Codecs) release() { x.encoders.Add(-1) }

// DeclaredWindow is the receive window to declare to a new peer: MaxWindow,
// at most 64 KiB in the low-memory mode. It is also that session's hard
// receive limit (Limits.RecvWindow).
func (x *Codecs) DeclaredWindow(l Limits) uint64 {
	w, ok := value(l.MaxWindow, DefaultMaxWindow)
	if !ok {
		w = maxDeclaredWindow
	}
	w = min(w, maxDeclaredWindow)
	if x.low {
		w = min(w, DefaultMaxWindowLow)
	}
	return uint64(w)
}

// recvWindow is the hard limit of the frames a stream receives.
func (x *Codecs) recvWindow(l Limits) uint64 {
	if l.RecvWindow != 0 {
		return l.RecvWindow
	}
	return x.DeclaredWindow(l)
}

// sendWindow is the largest window of the frames a stream sends: the
// configured one bounded by the peer's declaration; unlimited the peer's
// declaration, or 8 MiB without one.
func sendWindow(l Limits) uint64 {
	w, ok := value(l.SendWindow, DefaultSendWindow)
	switch {
	case !ok && l.PeerWindow != 0:
		return min(l.PeerWindow, maxDeclaredWindow)
	case !ok:
		return DefaultMaxWindow
	case l.PeerWindow != 0:
		return min(uint64(w), l.PeerWindow)
	}
	return uint64(w)
}

// idleOf is the idle time; 0 = never end frames on idleness.
func idleOf(l Limits) time.Duration {
	switch {
	case l.Idle == 0:
		return DefaultIdle
	case l.Idle < 0:
		return 0
	}
	return l.Idle
}

// stallOf is the stall bound in sweep generations: 3 × the idle time, or
// stallOff over the period SweepPeriod gives with no idle ending.
func stallOf(l Limits) uint64 {
	if idleOf(l) > 0 {
		return stallGens
	}
	return uint64(stallOff / idleOffRecheck)
}

// track registers a stream whose frame opened; untrack when it ends.
func (x *Codecs) track(c *stream) {
	x.mu.Lock()
	x.open[c] = struct{}{}
	x.mu.Unlock()
}

func (x *Codecs) untrack(c *stream) {
	x.mu.Lock()
	delete(x.open, c)
	x.mu.Unlock()
}

// trackRecv registers a stream that took a decoder for a frame;
// untrackRecv when it gives it back.
func (x *Codecs) trackRecv(c *stream) {
	x.mu.Lock()
	x.recv[c] = struct{}{}
	x.mu.Unlock()
}

func (x *Codecs) untrackRecv(c *stream) {
	x.mu.Lock()
	delete(x.recv, c)
	x.mu.Unlock()
}

// SweepPeriod is the time between two calls of Sweep: half the idle time
// (read from l on every period), at least 50 ms; 5 s when frames are not
// ended on idleness.
func SweepPeriod(l Limits) time.Duration {
	d := idleOf(l) / 2
	if d <= 0 {
		d = idleOffRecheck
	}
	return max(d, minSweepPeriod)
}

// Sweep advances the idle generation; the caller runs it once per
// SweepPeriod, one loop per process and no goroutine per stream. It ends
// the frames of the streams that wrote nothing for two whole generations,
// so a frame ends after an idle time in [idle, 1.5·idle). Ending writes
// the frame end to the stream, which may wait for flow control, so each is
// handed to spawn (nil: run here). It also resets the streams whose
// received frame got no new block for a stall time (3 × the idle time): a
// peer cannot pin a decoder with a frame it never ends. l gives the idle
// time.
func (x *Codecs) Sweep(spawn func(func()), l Limits) {
	g := x.gen.Add(1)
	endIdle, stall := idleOf(l) > 0, stallOf(l)
	var idle, stalled []*stream
	x.mu.Lock()
	for c := range x.open {
		if endIdle && c.lastGen.Load()+2 < g && c.ending.CompareAndSwap(false, true) {
			idle = append(idle, c)
		}
	}
	for c := range x.recv {
		if c.recvGen.Load()+stall < g {
			stalled = append(stalled, c)
		}
	}
	x.mu.Unlock()
	for _, c := range idle {
		f := func() { c.idleEnd(g) }
		if spawn == nil {
			f()
		} else {
			spawn(f)
		}
	}
	for _, c := range stalled {
		c.stalled()
	}
}
