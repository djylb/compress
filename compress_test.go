package compress

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"
)

func TestLowMemory(t *testing.T) {
	for _, c := range []struct {
		total uint64
		limit int64
		low   bool
	}{
		{math.MaxUint64, math.MaxInt64, false},
		{4 << 30, 2 << 30, false},
		{0, 0, false}, // unknown memory: normal
		{850 << 20, 425 << 20, true},
		{LowMemoryTotal, LowMemoryTotal / 2, false},
		{LowMemoryTotal - 1, (LowMemoryTotal - 1) / 2, true},
	} {
		if low, lim := LowMemory(c.total), MemLimit(c.total); low != c.low || lim != c.limit {
			t.Errorf("%d: low %v limit %d", c.total, low, lim)
		}
	}
}

func TestChoose(t *testing.T) {
	const unknown = Alg(99)
	for _, c := range []struct {
		want []Alg
		peer []Alg
		low  bool
		got  Alg
	}{
		{nil, []Alg{Zstd, Snappy}, false, Zstd},
		{nil, []Alg{Snappy, Zstd}, false, Snappy}, // the peer's order
		{nil, []Alg{unknown, Snappy}, false, Snappy},
		{nil, []Alg{Zstd, Snappy}, true, Snappy}, // low memory here
		{nil, []Alg{Zstd}, true, Zstd},
		{nil, nil, false, None},
		{nil, []Alg{unknown}, false, None},
		{nil, []Alg{None, Zstd}, false, Zstd},
		{[]Alg{Zstd}, []Alg{Snappy, Zstd}, true, Zstd}, // configuration wins
		{[]Alg{Zstd, Snappy}, []Alg{Snappy}, false, Snappy},
		{[]Alg{Zstd}, []Alg{Snappy}, false, None},
		{[]Alg{unknown, Snappy}, []Alg{unknown, Snappy}, false, Snappy},
		{[]Alg{None}, []Alg{None, Zstd}, false, None},
	} {
		x, _ := testCodecs(t, c.low)
		if g := x.Choose(c.want, c.peer); g != c.got {
			t.Errorf("Choose(%v, %v, low %v) = %v, want %v", c.want, c.peer, c.low, g, c.got)
		}
	}
	low, _ := testCodecs(t, true)
	if a := low.Algs(); !slices.Equal(a, []Alg{Snappy, Zstd}) {
		t.Fatalf("low Algs %v", a)
	}
	if a := tc.Algs(); !slices.Equal(a, []Alg{Zstd, Snappy}) {
		t.Fatalf("Algs %v", a)
	}
	a := tc.Algs()
	a[0] = None
	if tc.Algs()[0] != Zstd {
		t.Fatal("Algs is not a copy")
	}
	if g := Common([]Alg{Zstd, 7, Snappy}, []Alg{Snappy, Zstd}, []Alg{Zstd, Snappy}); !slices.Equal(g, []Alg{Zstd, Snappy}) {
		t.Fatalf("Common = %v", g)
	}
	if Common() != nil || len(Common(nil)) != 0 || !tc.Supported(Snappy) || tc.Supported(3) || tc.Supported(None) {
		t.Fatal("Common/Supported")
	}
}

// The registered algorithms decide Algs, Supported and the low-memory
// preference.
func TestRegistry(t *testing.T) {
	z, s := NewZstd(&fakeZstd{}), NewSnappy(fakeSnappy{})
	if z.ID() != Zstd || s.ID() != Snappy {
		t.Fatal("IDs")
	}
	sz, _ := testCodecs(t, false, s, z) // snappy registered first
	if a := sz.Algs(); !slices.Equal(a, []Alg{Snappy, Zstd}) {
		t.Fatalf("Algs %v", a)
	}
	if g := sz.Choose(nil, []Alg{Zstd, Snappy}); g != Zstd { // the peer's order decides
		t.Fatalf("Choose = %v", g)
	}
	only, _ := testCodecs(t, true, z)
	if only.Supported(Snappy) || !only.Low() || only.Choose(nil, []Alg{Snappy, Zstd}) != Zstd {
		t.Fatal("zstd only")
	}
	empty, err := NewCodecs(false)
	if err != nil || len(empty.Algs()) != 0 || empty.Choose(nil, []Alg{Zstd}) != None {
		t.Fatalf("no algorithms: %v", err)
	}
	if _, err := NewCodecs(false, z, z); err == nil {
		t.Fatal("algorithm registered twice")
	}
	if _, err := NewCodecs(false, Algorithm{}); err == nil {
		t.Fatal("zero Algorithm taken")
	}
	if _, err := NewCodecs(false, NewZstd(nil)); err == nil {
		t.Fatal("nil engine taken")
	}
	if _, err := NewCodecs(false, NewSnappy(nil)); err == nil {
		t.Fatal("nil engine taken")
	}
	if None.String() != "none" || Zstd.String() != "zstd" || Snappy.String() != "snappy" || Alg(7).String() != "alg(7)" {
		t.Fatal("String")
	}
}

func TestLimitDefaults(t *testing.T) {
	low, _ := testCodecs(t, true)
	for _, c := range []struct {
		l    Limits
		high uint64
		low  uint64
	}{
		{Limits{}, DefaultMaxWindow, DefaultMaxWindowLow},
		{Limits{MaxWindow: 32 << 10}, 32 << 10, 32 << 10},
		{Limits{MaxWindow: 1 << 20}, 1 << 20, DefaultMaxWindowLow},
		{Limits{MaxWindow: -1}, maxDeclaredWindow, DefaultMaxWindowLow},
		{Limits{MaxWindow: 1 << 40}, maxDeclaredWindow, DefaultMaxWindowLow},
	} {
		if g, l := tc.DeclaredWindow(c.l), low.DeclaredWindow(c.l); g != c.high || l != c.low {
			t.Errorf("%+v: declared %d (low %d), want %d (%d)", c.l, g, l, c.high, c.low)
		}
	}
	if tc.recvWindow(Limits{}) != DefaultMaxWindow || tc.recvWindow(Limits{RecvWindow: 5}) != 5 {
		t.Fatal("recvWindow")
	}
	for _, c := range []struct {
		l Limits
		w uint64
	}{
		{Limits{}, DefaultSendWindow},
		{Limits{SendWindow: 1 << 20}, 1 << 20},
		{Limits{PeerWindow: 8 << 10}, 8 << 10},
		{Limits{SendWindow: 4 << 10, PeerWindow: 8 << 10}, 4 << 10},
		{Limits{SendWindow: -1}, DefaultMaxWindow}, // unlimited, none declared
		{Limits{SendWindow: -1, PeerWindow: 1 << 20}, 1 << 20},
		{Limits{SendWindow: -1, PeerWindow: 1 << 40}, maxDeclaredWindow},
	} {
		if g := sendWindow(c.l); g != c.w {
			t.Errorf("%+v: send window %d, want %d", c.l, g, c.w)
		}
	}
	for _, c := range []struct {
		l      Limits
		idle   time.Duration
		period time.Duration
	}{
		{Limits{}, DefaultIdle, DefaultIdle / 2},
		{Limits{Idle: 2 * time.Second}, 2 * time.Second, time.Second},
		{Limits{Idle: time.Nanosecond}, time.Nanosecond, minSweepPeriod},
		{Limits{Idle: 10 * time.Millisecond}, 10 * time.Millisecond, minSweepPeriod},
		{Limits{Idle: -1}, 0, idleOffRecheck},
	} {
		if g := idleOf(c.l); g != c.idle {
			t.Errorf("%+v: idle %v", c.l, g)
		}
		if g := SweepPeriod(c.l); g != c.period {
			t.Errorf("%+v: period %v", c.l, g)
		}
	}
	if n, ok := value(0, 7); n != 7 || !ok {
		t.Fatal("value default")
	}
	if _, ok := value(-3, 7); ok {
		t.Fatal("value unlimited")
	}
	if n, ok := value(9, 7); n != 9 || !ok {
		t.Fatal("value set")
	}
}

func TestAvailable(t *testing.T) {
	low, _ := testCodecs(t, true)
	x, _ := testCodecs(t, false)
	for _, c := range []struct {
		x    *Codecs
		used int64
		l    Limits
		ok   bool
	}{
		{x, 0, Limits{}, true},
		{x, DefaultStreams - 1, Limits{}, true},
		{x, DefaultStreams, Limits{}, false},
		{low, DefaultStreamsLow - 1, Limits{}, true},
		{low, DefaultStreamsLow, Limits{}, false},
		{x, 1 << 20, Limits{Streams: -1}, true},
		{x, 1, Limits{Streams: 1}, false},
		{x, 0, Limits{Streams: 1}, true},
		{low, DefaultStreamsLow, Limits{Streams: 100}, true},
	} {
		c.x.encoders.Store(c.used)
		if g := c.x.Available(c.l); g != c.ok {
			t.Errorf("used %d %+v low %v: %v", c.used, c.l, c.x.Low(), g)
		}
		c.x.encoders.Store(0)
	}
}

func TestWrapErrors(t *testing.T) {
	a, _ := pipePair()
	if s, err := tc.Wrap(a, None, nil, Limits{}); err != nil || s != Stream(a) {
		t.Fatal("None must not wrap")
	}
	if _, err := tc.Wrap(a, 9, nil, Limits{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("unsupported: %v", err)
	}
	snappyOnly, _ := testCodecs(t, false, NewSnappy(fakeSnappy{}))
	if _, err := snappyOnly.Wrap(a, Zstd, nil, Limits{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("zstd not registered: %v", err)
	}
	if s, err := snappyOnly.Wrap(a, Snappy, nil, Limits{}); err != nil || s == nil {
		t.Fatal(err)
	}
}

func TestNilEngine(t *testing.T) {
	var engine *fakeZstd
	if _, err := NewCodecs(false, NewZstd(engine)); err == nil {
		t.Fatal("nil engine registered")
	}
}
