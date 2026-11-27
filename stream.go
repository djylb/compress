package compress

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
)

// Stream is an ordered byte stream with a half-close and an abort carrying
// a cause. The transport passed to Wrap must allow Read and Write to run
// concurrently and Close and Cancel to race with I/O and each other.
// CloseWrite must allow concurrent Read and Cancel.
// Both Close and Cancel must unblock pending I/O. Wrap serializes its
// compressed reads and writes independently, and serializes CloseWrite
// with writes. When alg is None, the transport's own concurrency rules
// apply to reads, writes and CloseWrite.
type Stream interface {
	io.Reader
	io.Writer
	// Close ends the stream gracefully in both directions.
	Close() error
	// CloseWrite ends the write direction (FIN); reading continues.
	CloseWrite() error
	// Cancel aborts both directions with cause: ErrCorrupt (wrapped) when
	// the peer sent invalid data, else the cause given to the wrapper's
	// own Cancel or a local decoder initialization error. Cancel must unblock
	// concurrent transport reads and writes.
	Cancel(cause error)
}

// ErrCorrupt is returned by Read for invalid, truncated, oversized-window
// or over-ratio input; the transport has been cancelled with an error
// that wraps it.
var ErrCorrupt = errors.New("compress: corrupt stream")

var errStalled = fmt.Errorf("%w: received frame stalled", ErrCorrupt)

// Adaptive skip: complete writes (Snappy chunks) through judgeBytes sent to the
// encoder are judged once; compressed to at least skipPercent of the input
// the direction turns passthrough for good.
const (
	judgeBytes  = 64 << 10
	skipPercent = 95
)

// Frame states of the zstd write side.
const (
	fNone = iota // no frame open: no codec state
	fEnc         // an encoder frame (and an encoder slot) is held
	fRaw         // a passthrough frame is open: no codec state
)

// Wrap returns s with alg applied to the bytes written and read through
// it, both directions independently. prefix are compressed bytes already
// read from s: they are decoded before s is read. Every Write is flushed (a
// zstd block or snappy chunks) before it returns; a zstd frame stays open
// while the stream writes and ends after the configured idle time (see
// Codecs.Sweep), on CloseWrite or Close. Cancel drops the codecs at once.
// Pass a supported algorithm or None. None returns s unchanged when prefix
// is empty. Wrap copies prefix.
func (x *Codecs) Wrap(s Stream, alg Alg, prefix []byte, l StreamLimits) (Stream, error) {
	if alg != None && !x.Supported(alg) {
		return nil, fmt.Errorf("%w: %v", ErrUnsupported, alg)
	}
	if len(prefix) > 0 {
		s = &prefixStream{Stream: s, prefix: slices.Clone(prefix)}
	}
	if alg == None {
		return s, nil
	}
	c := &stream{
		s: s, x: x, alg: alg,
		send: sendWindow(l), recv: x.recvWindow(l),
		maxRatio: l.MaxRatio, idlePeriods: x.streamIdlePeriods(l.Idle),
	}
	c.out.w = s
	c.in.r = s
	c.zf.src = src{c}
	c.sc.src, c.sc.x = src{c}, x
	return c, nil
}

// prefixStream owns only handshake read-ahead. All other I/O, including
// transport-specific write and half-close errors, passes through unchanged.
type prefixStream struct {
	Stream
	prefix []byte
	mu     sync.Mutex
}

func (s *prefixStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	if len(s.prefix) > 0 {
		n := copy(p, s.prefix)
		s.prefix = s.prefix[n:]
		if len(s.prefix) == 0 {
			s.prefix = nil
		}
		s.mu.Unlock()
		return n, nil
	}
	s.mu.Unlock()
	return s.Stream.Read(p)
}

func (s *prefixStream) clear() {
	s.mu.Lock()
	s.prefix = nil
	s.mu.Unlock()
}

func (s *prefixStream) Close() error {
	s.clear()
	return s.Stream.Close()
}
func (s *prefixStream) Cancel(cause error) {
	s.clear()
	s.Stream.Cancel(cause)
}

// stream is a compressing Stream. The write side (wmu) and the read side
// (rmu) are independent; the fields are ordered for size, each marked with
// the lock that guards it (w, r) or atomic.
type stream struct {
	enc         ZstdEncoder // w: fEnc only
	werr        error
	probeErr    error
	rerr        error         // r
	s           Stream        // the transport
	dec         *zdec         // r: zstd, inside a frame only
	x           *Codecs       //
	in          counter       // r
	out         wcounter      // w
	sc          snappyDec     // r: snappy, the chunk being served
	zf          zframe        // r: zstd frame parser
	maxRatio    int64         // read-side ratio limit
	idlePeriods uint64        // whole sweeps of idleness before ending a frame
	encIn       int64         // w: bytes through the encoder, for the adaptive skip
	encOut      int64         // w: their compressed size
	alg         Alg           //
	got         int64         // r: decompressed bytes
	rframe      int64         // r: zstd frames received
	recv        uint64        // hard limit of frames received
	waiting     atomic.Uint64 // generation + 1 while waiting for bytes inside a zstd frame
	send        uint64        // largest window sent
	lastGen     atomic.Uint64 // sweep generation of the last write
	state       int           // w: frame state
	frames      int64         // w: zstd frames sent
	rmu         sync.Mutex
	wmu         sync.Mutex

	cancel atomic.Bool // Cancel (or a stall reset): no frame end to write
	closed atomic.Bool // Close or Cancel: drop the encoder on exit
	ending atomic.Bool // an idle end is queued
	spill  byte        // r: a byte the frame-end probe read
	spilt  bool        // r
	wended bool        // w
	raw    bool        // w: passthrough for good, adaptive skip
	judged bool        // w
}

// counter counts the compressed bytes read and keeps the transport error.
type counter struct {
	r   io.Reader
	err error
	n   int64
}

func (c *counter) Read(p []byte) (int, error) {
	if c.err != nil {
		return 0, c.err
	}
	n, err := c.r.Read(p)
	c.n += int64(n)
	if err != nil {
		c.err = err
		if n > 0 {
			err = nil
		}
	}
	return n, err
}

// wcounter counts the bytes written to the transport.
type wcounter struct {
	w io.Writer
	n int64
}

func (c *wcounter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	if n < len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

// src tracks transport waits that can pin a zstd decoder.
type src struct{ c *stream }

func (s src) Read(p []byte) (int, error) {
	c := s.c
	if c.dec == nil {
		return c.in.Read(p)
	}
	c.waiting.Store(c.x.gen.Load() + 1)
	n, err := c.in.Read(p)
	c.waiting.Store(0)
	return n, err
}

func (c *stream) Write(p []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.werr != nil {
		return 0, c.werr
	}
	if c.wended || c.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	var n int
	var err error
	if c.alg == Zstd {
		n, err = c.writeZstd(p)
	} else {
		n, err = c.writeSnappy(p)
	}
	c.lastGen.Store(c.x.gen.Load())
	return n, c.writeError(err)
}

func (c *stream) writeError(err error) error {
	if err != nil && c.werr == nil {
		c.werr = err
		c.abandon()
	}
	return c.werr
}

// judge counts n input bytes that went through the encoder as out bytes
// and decides the adaptive skip once; wmu held.
func (c *stream) judge(n, out int64) {
	if c.judged {
		return
	}
	c.encIn += n
	c.encOut += out
	if c.encIn >= judgeBytes {
		c.judged = true
		c.raw = c.encOut*100 >= c.encIn*skipPercent
	}
}

// endFrame ends the open zstd frame and returns its state; wmu held.
func (c *stream) endFrame() error {
	var err error
	switch c.state {
	case fNone:
		return nil
	case fEnc:
		err = c.enc.Close()
		c.dropEnc()
	case fRaw:
		_, err = c.out.Write(zstdRawEnd)
	}
	c.state = fNone
	c.x.untrack(c)
	return err
}

// dropEnc returns the encoder and its slot without ending the frame; wmu
// held.
func (c *stream) dropEnc() {
	if c.enc != nil {
		c.x.putEncoder(c.send, c.enc)
		c.enc = nil
		c.x.release()
	}
}

// idleEnd rechecks activity after acquiring the write lock.
func (c *stream) idleEnd(g uint64) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	defer c.ending.Store(false)
	if c.idleDue(g) && !c.closed.Load() && !c.wended {
		_ = c.writeError(c.endFrame())
	}
}

// Claim the same transport wait that Sweep observed. Every new wait after
// selection starts in a later generation, including waits in another frame.
func (c *stream) stalled(wait uint64) {
	if c.waiting.CompareAndSwap(wait, 0) {
		c.Cancel(errStalled)
	}
}

// finishFrame writes the last framing bytes, including an identifier or a
// frame for an empty stream. wmu held.
func (c *stream) finishFrame() error {
	if c.alg == Snappy && c.out.n == 0 {
		_, err := c.out.Write(snappyID)
		return err
	}
	if c.alg != Zstd {
		return nil
	}
	if c.state == fNone && c.frames == 0 {
		_, err := c.out.Write(c.emptyFrame())
		return err
	}
	return c.endFrame()
}

// endWrite ends the write direction once. A half-close still sends FIN
// after a write failure so the peer can finish reading. wmu held.
func (c *stream) endWrite(halfClose bool) error {
	if c.cancel.Load() {
		if c.werr != nil {
			return c.werr
		}
		return io.ErrClosedPipe
	}
	if c.wended {
		return c.werr
	}
	c.wended = true
	err := c.werr
	if err == nil {
		err = c.finishFrame()
	}
	if halfClose {
		if finErr := c.s.CloseWrite(); err == nil {
			err = finErr
		}
	}
	return c.writeError(err)
}

// CloseWrite ends the compressed stream, then sends FIN.
func (c *stream) CloseWrite() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.endWrite(true)
}

// Close waits for pending writes and finishes their frame. Cancel interrupts
// this wait when the peer stops reading.
func (c *stream) Close() error {
	c.closed.Store(true)
	c.wmu.Lock()
	err := c.endWrite(false)
	c.wmu.Unlock()
	if cerr := c.s.Close(); err == nil {
		err = cerr
	}
	c.closeReader()
	return err
}

func (c *stream) abort(cause error) {
	c.cancel.Store(true)
	c.closed.Store(true)
	c.s.Cancel(cause)
	c.wmu.Lock()
	c.abandon()
	c.wmu.Unlock()
}

func (c *stream) Cancel(cause error) {
	c.abort(cause)
	c.closeReader()
}

// abandon drops the write side's state; wmu held.
func (c *stream) abandon() {
	c.dropEnc()
	if c.state != fNone {
		c.state = fNone
		c.x.untrack(c)
	}
}

func (c *stream) closeReader() {
	c.rmu.Lock()
	defer c.rmu.Unlock()
	c.releaseDec()
	if c.rerr == nil {
		c.rerr = io.ErrClosedPipe
	}
}

// releaseDec returns the decoder and the chunk buffers; rmu held.
func (c *stream) releaseDec() {
	if c.dec != nil {
		c.dec.put()
		c.dec = nil
		c.x.untrackRecv(c)
	}
	c.sc.release()
}

func (c *stream) Read(p []byte) (int, error) {
	c.rmu.Lock()
	defer c.rmu.Unlock()
	if c.rerr != nil {
		return 0, c.rerr
	}
	if len(p) == 0 {
		return 0, nil
	}
	if c.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	var n int
	var err error
	if c.alg == Zstd {
		n, err = c.readZstd(p)
	} else {
		n, err = c.sc.Read(p)
	}
	c.got += int64(n)
	if exceedsRatio(c.got, c.in.n, c.maxRatio) {
		return 0, c.fail(errors.New("compression ratio exceeded"))
	}
	switch {
	case c.rerr != nil:
		c.releaseDec()
		return n, c.rerr
	case err == nil:
		if c.closed.Load() {
			c.releaseDec()
		}
		return n, nil
	case errors.Is(err, io.EOF):
		// the compressed stream ended properly
	case c.in.err != nil && !errors.Is(c.in.err, io.EOF) && errors.Is(err, c.in.err):
		// the transport failed: pass it through
	default:
		return n, c.fail(err)
	}
	c.releaseDec()
	c.rerr = err
	return n, err
}

// fail resets the stream with ErrCorrupt; rmu held.
func (c *stream) fail(cause error) error {
	c.rerr = fmt.Errorf("%w: %w", ErrCorrupt, cause)
	c.abort(c.rerr)
	c.releaseDec()
	return c.rerr
}

func (c *stream) idleDue(g uint64) bool {
	return c.idlePeriods != 0 && c.lastGen.Load()+c.idlePeriods < g
}

func exceedsRatio(plain, wire, limit int64) bool {
	ratio, limited := value(limit, DefaultMaxRatio)
	return limited && plain > ratioSlack && (plain-ratioSlack-1)/ratio >= wire
}
