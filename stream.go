package compress

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// Stream is the transport of a compressed stream: an ordered byte stream
// with a half-close and an abort carrying a cause.
type Stream interface {
	io.Reader
	io.Writer
	// Close ends the stream gracefully in both directions.
	Close() error
	// CloseWrite ends the write direction (FIN); reading continues.
	CloseWrite() error
	// Cancel aborts both directions with cause: ErrCorrupt (wrapped) when
	// the peer sent invalid data, else the cause given to the wrapper's
	// own Cancel.
	Cancel(cause error)
}

// ErrCorrupt is returned by Read for invalid, truncated, oversized-window
// or over-ratio input; the transport has been cancelled with an error
// that wraps it.
var ErrCorrupt = errors.New("compress: corrupt stream")

var errStalled = fmt.Errorf("%w: received frame stalled", ErrCorrupt)

// Adaptive skip: the first judgeBytes a direction sends through the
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
// while the stream writes and ends after Limits.Idle without writes (see
// Sweep), on CloseWrite or Close; Cancel drops the codecs at once. alg must
// be Supported (else ErrUnsupported); None returns s unchanged.
func (x *Codecs) Wrap(s Stream, alg Alg, prefix []byte, l Limits) (Stream, error) {
	if alg == None {
		return s, nil
	}
	if !x.Supported(alg) {
		return nil, fmt.Errorf("%w: %v", ErrUnsupported, alg)
	}
	c := &stream{s: s, x: x, alg: alg, lim: l, prefix: prefix, send: sendWindow(l), recv: x.recvWindow(l)}
	c.out.w = s
	c.in.r = s
	c.zf.src = src{c}
	c.sc.src, c.sc.x = src{c}, x
	return c, nil
}

// stream is a compressing Stream. The write side (wmu) and the read side
// (rmu) are independent; the fields are ordered for size, each marked with
// the lock that guards it (w, r) or atomic.
type stream struct {
	enc     ZstdEncoder   // w: fEnc only
	rerr    error         // r
	s       Stream        // the transport
	dec     *zdec         // r: zstd, inside a frame only
	x       *Codecs       //
	in      counter       // r
	out     wcounter      // w
	sc      snappyDec     // r: snappy, the chunk being served
	prefix  []byte        // r: compressed bytes read before Wrap
	zf      zframe        // r: zstd frame parser
	lim     Limits        //
	encIn   int64         // w: bytes through the encoder, for the adaptive skip
	encOut  int64         // w: their compressed size
	alg     Alg           //
	got     int64         // r: decompressed bytes
	rframe  int64         // r: zstd frames received
	recv    uint64        // hard limit of frames received
	recvGen atomic.Uint64 // sweep generation of the last bytes of a received frame
	send    uint64        // largest window sent
	lastGen atomic.Uint64 // sweep generation of the last write
	state   int           // w: frame state
	frames  int64         // w: zstd frames sent
	rmu     sync.Mutex
	wmu     sync.Mutex
	rwait   atomic.Bool // a Read waits on the transport
	endHeld atomic.Bool // idleEnd holds wmu (briefly: a frame end)
	cancel  atomic.Bool // Cancel (or a stall reset): no frame end to write
	closed  atomic.Bool // Close or Cancel: drop the encoder on exit
	ending  atomic.Bool // an idle end is queued
	spill   byte        // r: a byte the frame-end probe read
	spilt   bool        // r
	wended  bool        // w
	raw     bool        // w: passthrough for good, adaptive skip
	judged  bool        // w
}

// counter counts the compressed bytes read and keeps the transport error.
type counter struct {
	r   io.Reader
	err error
	n   int64
}

func (c *counter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if err != nil {
		c.err = err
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
	return n, err
}

// src is what the decoders read: the prefix, then the transport.
type src struct{ c *stream }

func (s src) Read(p []byte) (int, error) {
	c := s.c
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.in.n += int64(n)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	c.rwait.Store(true)
	n, err := c.in.Read(p)
	c.rwait.Store(false)
	if n > 0 {
		c.recvGen.Store(c.x.gen.Load())
	}
	return n, err
}

func (c *stream) Write(p []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	defer c.dropIfClosed()
	if c.wended {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	c.lastGen.Store(c.x.gen.Load())
	if c.alg == Zstd {
		return c.writeZstd(p)
	}
	if err := c.writeSnappy(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// judge counts n input bytes that went through the encoder as out bytes
// and decides the adaptive skip once; wmu held.
func (c *stream) judge(n, out int64) {
	c.encIn += n
	c.encOut += out
	if !c.judged && c.encIn >= judgeBytes {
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

// idleEnd ends the frame if the stream has not written since generation
// g-2 (Sweep).
func (c *stream) idleEnd(g uint64) {
	c.wmu.Lock()
	c.endHeld.Store(true)
	defer c.wmu.Unlock()
	defer c.endHeld.Store(false)
	defer c.dropIfClosed()
	c.ending.Store(false)
	if c.lastGen.Load()+2 < g && !c.wended {
		_ = c.endFrame() // a failed write fails the next Write too
	}
}

// stalled resets a stream whose received frame got no new bytes for too
// long while its reader waited (Sweep): the transport is cancelled with
// ErrCorrupt, and the waiting Read returns and gives the decoder back.
func (c *stream) stalled() {
	if !c.rwait.Load() {
		return // the reader is slow, not the peer: the data waits for it
	}
	c.x.untrackRecv(c)
	c.cancel.Store(true)
	c.closed.Store(true)
	c.s.Cancel(errStalled)
}

// finish ends the compressed stream; wmu held. A zstd stream has at least
// one frame, so an empty one gets an empty frame.
func (c *stream) finish() error {
	if c.wended {
		return nil
	}
	c.wended = true
	if c.alg != Zstd {
		return nil
	}
	if c.state == fNone && c.frames == 0 {
		_, err := c.out.Write(c.emptyFrame())
		return err
	}
	return c.endFrame()
}

// CloseWrite ends the compressed stream, then sends FIN.
func (c *stream) CloseWrite() error {
	c.wmu.Lock()
	err := c.finish()
	c.wmu.Unlock()
	if err != nil {
		return err
	}
	return c.s.CloseWrite()
}

// Close ends the compressed stream if still open, closes the stream and
// releases the codecs.
func (c *stream) Close() error {
	c.closed.Store(true)
	var err error
	locked := c.wmu.TryLock()
	if !locked && c.endHeld.Load() {
		c.wmu.Lock() // an idle frame end is being written: wait for it
		locked = true
	}
	if locked {
		err = c.finish()
		c.abandon()
		c.wmu.Unlock()
	}
	if cerr := c.s.Close(); err == nil {
		err = cerr
	}
	c.releaseDecNow()
	return err
}

// Cancel resets the stream with cause and drops the codecs without ending
// them.
func (c *stream) Cancel(cause error) {
	c.cancel.Store(true)
	c.closed.Store(true)
	c.s.Cancel(cause)
	if c.wmu.TryLock() {
		c.abandon()
		c.wmu.Unlock()
	}
	c.releaseDecNow()
}

// abandon drops the write side's state; wmu held.
func (c *stream) abandon() {
	c.wended = true
	c.dropEnc()
	if c.state != fNone {
		c.state = fNone
		c.x.untrack(c)
	}
}

// dropIfClosed gives the write side's state back once the stream was
// closed while wmu was held; after Close (not Cancel) it first ends the
// frame so the peer sees a clean end where the transport still takes it.
// wmu held.
func (c *stream) dropIfClosed() {
	if !c.closed.Load() {
		return
	}
	if !c.cancel.Load() {
		_ = c.finish()
	}
	c.abandon()
}

// releaseDecNow releases the read side unless a Read is in it (that Read
// fails on the closed transport and releases it).
func (c *stream) releaseDecNow() {
	if c.rmu.TryLock() {
		c.releaseDec()
		if c.rerr == nil {
			c.rerr = io.ErrClosedPipe
		}
		c.rmu.Unlock()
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
	var n int
	var err error
	if c.alg == Zstd {
		n, err = c.readZstd(p)
	} else {
		n, err = c.sc.Read(p)
	}
	c.got += int64(n)
	if ratio, ok := value(c.lim.MaxRatio, DefaultMaxRatio); ok && c.got > ratioSlack && (c.got-ratioSlack)/max(ratio, 1) > c.in.n {
		return 0, c.fail(errors.New("compression ratio exceeded"))
	}
	switch {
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
	c.s.Cancel(c.rerr)
	c.closed.Store(true)
	c.releaseDec()
	return c.rerr
}
