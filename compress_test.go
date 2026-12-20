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
		x, _ := testCodecs(t, Config{Low: c.low})
		if g := x.Choose(c.want, c.peer); g != c.got {
			t.Errorf("Choose(%v, %v, low %v) = %v, want %v", c.want, c.peer, c.low, g, c.got)
		}
	}
	low, _ := testCodecs(t, Config{Low: true})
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
	sz, _ := testCodecs(t, Config{}, s, z) // snappy registered first
	if a := sz.Algs(); !slices.Equal(a, []Alg{Snappy, Zstd}) {
		t.Fatalf("Algs %v", a)
	}
	if g := sz.Choose(nil, []Alg{Zstd, Snappy}); g != Zstd { // the peer's order decides
		t.Fatalf("Choose = %v", g)
	}
	only, _ := testCodecs(t, Config{Low: true}, z)
	if only.Supported(Snappy) || !only.Low() || only.Choose(nil, []Alg{Snappy, Zstd}) != Zstd {
		t.Fatal("zstd only")
	}
	empty, err := NewCodecs(Config{})
	if err != nil || len(empty.Algs()) != 0 || empty.Choose(nil, []Alg{Zstd}) != None {
		t.Fatalf("no algorithms: %v", err)
	}
	if _, err := NewCodecs(Config{}, z, z); err == nil {
		t.Fatal("algorithm registered twice")
	}
	if _, err := NewCodecs(Config{}, Algorithm{}); err == nil {
		t.Fatal("zero Algorithm taken")
	}
	if _, err := NewCodecs(Config{}, NewZstd(nil)); err == nil {
		t.Fatal("nil engine taken")
	}
	if _, err := NewCodecs(Config{}, NewSnappy(nil)); err == nil {
		t.Fatal("nil engine taken")
	}
	if None.String() != "none" || Zstd.String() != "zstd" || Snappy.String() != "snappy" || Alg(7).String() != "alg(7)" {
		t.Fatal("String")
	}
}

func TestLimitDefaults(t *testing.T) {
	low, _ := testCodecs(t, Config{Low: true})
	for _, c := range []struct {
		w    int64
		high int64
		low  int64
	}{
		{0, DefaultMaxWindow, DefaultMaxWindowLow},
		{32 << 10, 32 << 10, 32 << 10},
		{1 << 20, 1 << 20, DefaultMaxWindowLow},
		{-1, maxDeclaredWindow, DefaultMaxWindowLow},
		{1 << 40, maxDeclaredWindow, DefaultMaxWindowLow},
	} {
		x, _ := testCodecs(t, Config{MaxWindow: c.w})
		lx, _ := testCodecs(t, Config{Low: true, MaxWindow: c.w})
		if g, l := x.DeclaredWindow(), lx.DeclaredWindow(); g != c.high || l != c.low {
			t.Errorf("%d: declared %d (low %d), want %d (%d)", c.w, g, l, c.high, c.low)
		}
	}
	if tc.recvWindow(StreamLimits{}) != DefaultMaxWindow || low.recvWindow(StreamLimits{}) != DefaultMaxWindowLow ||
		tc.recvWindow(StreamLimits{RecvWindow: 5}) != 5 || low.recvWindow(StreamLimits{RecvWindow: -1}) != maxDeclaredWindow {
		t.Fatal("recvWindow")
	}
	for _, c := range []struct {
		l StreamLimits
		w uint64
	}{
		{StreamLimits{}, DefaultSendWindow},
		{StreamLimits{SendWindow: 1 << 20}, 1 << 20},
		{StreamLimits{PeerWindow: 8 << 10}, 8 << 10},
		{StreamLimits{SendWindow: 4 << 10, PeerWindow: 8 << 10}, 4 << 10},
		{StreamLimits{SendWindow: -1}, maxDeclaredWindow},
		{StreamLimits{SendWindow: -1, PeerWindow: -1}, maxDeclaredWindow},
		{StreamLimits{PeerWindow: -1}, DefaultSendWindow},
		{StreamLimits{SendWindow: 1 << 40}, maxDeclaredWindow},
		{StreamLimits{SendWindow: -1, PeerWindow: 1 << 20}, 1 << 20},
		{StreamLimits{SendWindow: -1, PeerWindow: 1 << 40}, maxDeclaredWindow},
	} {
		if g := sendWindow(c.l); g != c.w {
			t.Errorf("%+v: send window %d, want %d", c.l, g, c.w)
		}
	}
	for _, c := range []struct {
		config Config
		idle   time.Duration
		period time.Duration
	}{
		{Config{}, DefaultIdle, DefaultIdle / 2},
		{Config{Idle: 2 * time.Second}, 2 * time.Second, time.Second},
		{Config{Idle: time.Nanosecond}, time.Nanosecond, minSweepPeriod},
		{Config{Idle: 10 * time.Millisecond}, 10 * time.Millisecond, minSweepPeriod},
		{Config{Idle: -1}, -1, idleOffRecheck},
	} {
		x, _ := testCodecs(t, c.config)
		if g := x.idleTime(); g != c.idle {
			t.Errorf("%+v: idle %v", c.config, g)
		}
		if g := x.SweepPeriod(); g != c.period {
			t.Errorf("%+v: period %v", c.config, g)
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
	for _, c := range []struct {
		config Config
		used   int64
		ok     bool
	}{
		{Config{}, 0, true},
		{Config{}, DefaultStreams - 1, true},
		{Config{}, DefaultStreams, false},
		{Config{Low: true}, DefaultStreamsLow - 1, true},
		{Config{Low: true}, DefaultStreamsLow, false},
		{Config{Streams: -1}, 1 << 20, true},
		{Config{DisableEncoding: true}, 0, false},
		{Config{DisableEncoding: true, Low: true, Streams: -1}, 0, false},
		{Config{DisableEncoding: true, Streams: 1}, 0, false},
		{Config{Streams: 1}, 1, false},
		{Config{Streams: 1}, 0, true},
		{Config{Low: true, Streams: 100}, DefaultStreamsLow, true},
	} {
		x, _ := testCodecs(t, c.config)
		x.encoders.Store(c.used)
		if g := x.Available(); g != c.ok {
			t.Errorf("used %d %+v: %v", c.used, c.config, g)
		}
	}
}

func TestWrapErrors(t *testing.T) {
	a, _ := pipePair()
	if s, err := tc.Wrap(a, None, nil, StreamLimits{}); err != nil || s != Stream(a) {
		t.Fatal("None must not wrap")
	}
	if _, err := tc.Wrap(a, 9, nil, StreamLimits{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("unsupported: %v", err)
	}
	snappyOnly, _ := testCodecs(t, Config{}, NewSnappy(fakeSnappy{}))
	if _, err := snappyOnly.Wrap(a, Zstd, nil, StreamLimits{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("zstd not registered: %v", err)
	}
	if s, err := snappyOnly.Wrap(a, Snappy, nil, StreamLimits{}); err != nil || s == nil {
		t.Fatal(err)
	}
}

func TestNilEngine(t *testing.T) {
	var engine *fakeZstd
	if _, err := NewCodecs(Config{}, NewZstd(engine)); err == nil {
		t.Fatal("nil engine registered")
	}
}
