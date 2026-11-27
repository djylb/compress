package compress

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"sync"
)

// minWindow is the smallest window a frame descriptor can give.
const minWindow = 1 << 10

var errWindow = errors.New("compress: zstd window size exceeded")

// Passthrough: zstd frames of raw blocks, written without codec state. A
// frame's window, and so its largest block, is min(16 KiB, the send
// window).
const rawBlockMax = 16 << 10

// Read-only byte strings of the framing.
var (
	zstdMagic  = []byte{0x28, 0xb5, 0x2f, 0xfd} //nolint:gochecknoglobals // constant frame magic
	zstdRawEnd = []byte{0x01, 0x00, 0x00}       //nolint:gochecknoglobals // last raw block, size 0
)

// pow2Floor is the largest power of two ≤ w (w ≥ 1).
func pow2Floor(w uint64) uint64 { return 1 << (63 - bits.LeadingZeros64(w)) }

// windowDesc is the window descriptor of a power-of-two window ≥ 1 KiB.
func windowDesc(w uint64) byte { return byte(bits.TrailingZeros64(w)-10) << 3 }

// encWindow and rawWindow are the windows of the encoder and passthrough
// frames of a stream sending at most send (≥ 1 KiB).
func encWindow(send uint64) uint64 { return pow2Floor(min(send, maxDeclaredWindow)) }
func rawWindow(send uint64) uint64 { return pow2Floor(min(send, rawBlockMax)) }

func poolOf(m *sync.Map, key uint64) *sync.Pool {
	if p, ok := m.Load(key); ok {
		return p.(*sync.Pool)
	}
	p, _ := m.LoadOrStore(key, &sync.Pool{})
	return p.(*sync.Pool)
}

func (x *Codecs) getEncoder(win uint64, w io.Writer) (ZstdEncoder, error) {
	e, _ := poolOf(&x.zenc, win).Get().(ZstdEncoder)
	if e == nil {
		var err error
		if e, err = x.zstd.NewEncoder(win); err != nil {
			return nil, err
		}
	}
	e.Reset(w)
	return e, nil
}

func (x *Codecs) putEncoder(send uint64, e ZstdEncoder) {
	e.Reset(nil)
	if p, ok := x.zenc.Load(encWindow(send)); ok {
		p.(*sync.Pool).Put(e)
	}
}

// writeZstd sends p in the open frame, opening one first: an encoder frame
// when a slot is free and the direction compresses, else passthrough. A
// passthrough frame gives way to an encoder frame as soon as a slot is
// free. wmu held.
func (c *stream) writeZstd(p []byte) (int, error) {
	if c.send < minWindow {
		return c.writeTiny(p)
	}
	if c.state == fRaw && !c.raw && c.x.acquire(c.lim) {
		if err := c.endFrame(); err != nil {
			c.x.release()
			return 0, err
		}
		if err := c.openEnc(); err != nil {
			return 0, err
		}
	}
	if c.state == fNone {
		if !c.raw && c.x.acquire(c.lim) {
			if err := c.openEnc(); err != nil {
				return 0, err
			}
		} else {
			c.state = fRaw
			c.frames++
			c.x.track(c)
			return c.writeRaw(p, true)
		}
	}
	if c.state == fRaw {
		return c.writeRaw(p, false)
	}
	before := c.out.n
	n, err := c.enc.Write(p)
	if err != nil {
		return n, err
	}
	if err := c.enc.Flush(); err != nil {
		return n, err
	}
	c.judge(int64(len(p)), c.out.n-before)
	if c.raw {
		// p is out; a failed frame end still reports it (later writes
		// open passthrough frames).
		return len(p), c.endFrame()
	}
	return len(p), nil
}

// openEnc opens an encoder frame; the slot is taken (and given back when
// the engine fails). wmu held.
func (c *stream) openEnc() error {
	e, err := c.x.getEncoder(encWindow(c.send), &c.out)
	if err != nil {
		c.x.release()
		return err
	}
	c.enc = e
	c.state = fEnc
	c.frames++
	c.x.track(c)
	return nil
}

// writeRaw writes p as raw blocks of the open passthrough frame, its
// header first when head; it returns how much of p went out. wmu held.
func (c *stream) writeRaw(p []byte, head bool) (int, error) {
	win := rawWindow(c.send)
	bp := c.x.getBuf()
	defer c.x.putBuf(bp)
	b := *bp
	w := b[:0]
	if head {
		w = append(w, zstdMagic...)
		w = append(w, 0x00, windowDesc(win)) // no size, no checksum
	}
	sent, held := 0, 0
	for i := 0; i < len(p); {
		n := min(len(p)-i, int(win))
		h := uint32(n) << 3 // raw block, not last
		w = append(w, byte(h), byte(h>>8), byte(h>>16))
		w = append(w, p[i:i+n]...)
		i += n
		held += n
		if i < len(p) && len(w)+3+int(win) <= len(b) {
			continue
		}
		if written, err := c.out.Write(w); err != nil {
			if written == len(w) {
				return sent + held, err
			}
			if head {
				written -= 6
			}
			// Before the final (possibly smaller) block all blocks are full.
			return sent + max(0, written)/(3+int(win))*int(win), err
		}
		head = false
		sent += held
		w, held = b[:0], 0
	}
	return sent, nil
}

// writeTiny sends p for a peer that declared a window below 1 KiB, the
// smallest a window descriptor can give: single-segment frames of one raw
// block each, no larger than the declaration. wmu held.
func (c *stream) writeTiny(p []byte) (int, error) {
	bp := c.x.getBuf()
	defer c.x.putBuf(bp)
	b := *bp
	sent := 0
	for sent < len(p) {
		n := min(len(p)-sent, int(max(c.send, 1)))
		w := b[:0]
		w = append(w, tinyHead(n)...)
		h := uint32(n)<<3 | 1 // last raw block
		w = append(w, byte(h), byte(h>>8), byte(h>>16))
		w = append(w, p[sent:sent+n]...)
		if written, err := c.out.Write(w); err != nil {
			if written == len(w) {
				sent += n
			}
			return sent, err
		}
		c.frames++
		sent += n
	}
	return sent, nil
}

// tinyHead is the header of a single-segment frame of n < 1024 bytes:
// the content size (one byte below 256, else two bytes minus 256) is the
// window.
func tinyHead(n int) []byte {
	if n < 256 {
		return []byte{0x28, 0xb5, 0x2f, 0xfd, 0x20, byte(n)}
	}
	return []byte{0x28, 0xb5, 0x2f, 0xfd, 0x60, byte(n - 256), byte((n - 256) >> 8)}
}

// emptyFrame is the frame of a stream that sent nothing.
func (c *stream) emptyFrame() []byte {
	if c.send < minWindow {
		return append(tinyHead(0), zstdRawEnd...)
	}
	return append(append(append([]byte{}, zstdMagic...), 0x00, windowDesc(rawWindow(c.send))), zstdRawEnd...)
}

// zdec is a pooled decoder.
type zdec struct {
	ZstdDecoder
	pool *sync.Pool
}

func (d *zdec) put() {
	if d.Reset(nil) == nil {
		d.pool.Put(d)
	}
}

func (x *Codecs) getDecoder(hard uint64, r io.Reader) (*zdec, error) {
	win := max(min(hard, maxDeclaredWindow), minWindow) // zframe enforces hard exactly
	win = 1 << bits.Len64(win-1)
	p := poolOf(&x.zdec, win)
	d, _ := p.Get().(*zdec)
	if d == nil {
		z, err := x.zstd.NewDecoder(win)
		if err != nil {
			return nil, err
		}
		d = &zdec{ZstdDecoder: z}
	}
	d.pool = p
	if err := d.Reset(r); err != nil {
		return nil, err
	}
	return d, nil
}

// readZstd reads the current frame, taking a decoder at a frame's first
// bytes and returning it at the frame's end; rmu held.
// io.EOF is the end of the stream at a frame boundary.
func (c *stream) readZstd(p []byte) (int, error) {
	if c.spilt {
		p[0], c.spilt = c.spill, false
		return 1, nil
	}
	if c.probeErr != nil {
		return 0, c.probeErr
	}
	for {
		if c.dec == nil {
			if err := c.zf.start(c.recv); err != nil {
				if errors.Is(err, io.EOF) && c.rframe == 0 && !c.zf.skipped {
					return 0, errors.New("no zstd frame") // the end writes a frame even for no data
				}
				return 0, err
			}
			d, err := c.x.getDecoder(c.recv, &c.zf)
			if err != nil {
				c.rerr = err
				c.abort(err)
				return 0, err
			}
			c.dec = d
			c.x.trackRecv(c)
		}
		n, err := c.dec.Read(p)
		switch {
		case errors.Is(err, io.EOF):
			if !c.zf.done() { // the decoder stopped inside the frame
				if c.zf.err != nil {
					return n, c.zf.err
				}
				return n, io.ErrUnexpectedEOF
			}
			c.endDecFrame()
			if n > 0 {
				return n, nil
			}
			continue
		case err != nil:
			return n, err
		}
		if n > 0 && c.zf.done() {
			// All of the frame is in the decoder: find out whether its
			// output is used up, so the decoder goes back without
			// waiting for the next Read (the probe cannot block).
			var b [1]byte
			m, perr := c.dec.Read(b[:])
			if m == 1 {
				c.spill, c.spilt = b[0], true
			}
			if errors.Is(perr, io.EOF) {
				c.endDecFrame()
			} else if perr != nil {
				c.endDecFrame()
				c.probeErr = perr
			}
		}
		if n > 0 {
			return n, nil
		}
	}
}

func (c *stream) endDecFrame() {
	c.dec.put()
	c.dec = nil
	c.x.untrackRecv(c)
	c.rframe++
}

var errFrame = errors.New("not a zstd frame")

// zframe passes exactly one zstd frame from src to the decoder, then
// reports io.EOF: it parses the frame and block headers (not the blocks),
// so the decoder is returned at the frame's end even when no more data
// follows, and it enforces the window limit exactly.
type zframe struct {
	src     io.Reader
	err     error
	hi      int // hdr[hi:hn] still to serve
	hn      int
	left    int64  // bytes of the current block (or checksum) to pass
	win     uint64 // the frame's window
	hdr     [18]byte
	skipped bool // a skippable frame was seen
	crc     bool // the frame ends with a checksum
	last    bool // the current block is the last
	tail    bool // the checksum was queued
	in      bool // inside a frame
}

// start reads the next frame's header, skipping skippable frames, and
// refuses a window above hard; io.EOF at a clean frame boundary.
func (z *zframe) start(hard uint64) error {
	for {
		*z = zframe{src: z.src, skipped: z.skipped}
		if n, err := io.ReadFull(z.src, z.hdr[:4]); err != nil {
			if n == 0 && err == io.EOF {
				return io.EOF
			}
			return z.fail(short(err))
		}
		magic := binary.LittleEndian.Uint32(z.hdr[:4])
		if magic&0xfffffff0 == 0x184d2a50 { // skippable frame
			if _, err := io.ReadFull(z.src, z.hdr[:4]); err != nil {
				return z.fail(short(err))
			}
			skip := int64(binary.LittleEndian.Uint32(z.hdr[:4]))
			if err := skipBytes(z.src, skip); err != nil {
				return z.fail(err)
			}
			z.skipped = true
			continue
		}
		if magic != 0xfd2fb528 {
			return z.fail(errFrame)
		}
		if _, err := io.ReadFull(z.src, z.hdr[4:5]); err != nil {
			return z.fail(short(err))
		}
		fhd := z.hdr[4]
		single := fhd&0x20 != 0
		did := [4]int{0, 1, 2, 4}[fhd&3]
		fcs := [4]int{0, 2, 4, 8}[fhd>>6]
		if single && fhd>>6 == 0 {
			fcs = 1
		}
		wd := 0
		if !single {
			wd = 1
		}
		n := wd + did + fcs
		if _, err := io.ReadFull(z.src, z.hdr[5:5+n]); err != nil {
			return z.fail(short(err))
		}
		if single {
			var v uint64
			for i := fcs - 1; i >= 0; i-- {
				v = v<<8 | uint64(z.hdr[5+did+i])
			}
			if fcs == 2 {
				v += 256
			}
			z.win = v
		} else {
			d := z.hdr[5]
			base := uint64(1) << (10 + d>>3)
			z.win = base + base/8*uint64(d&7)
		}
		if z.win > hard {
			return z.fail(fmt.Errorf("%w: frame window %d above %d", errWindow, z.win, hard))
		}
		z.hn, z.crc, z.in = 5+n, fhd&4 != 0, true
		return nil
	}
}

func (z *zframe) fail(err error) error {
	z.err = err
	return err
}

// short maps a read error inside a unit: an end is truncation, a transport
// error passes through.
func short(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// done reports whether the whole frame was passed.
func (z *zframe) done() bool {
	return z.in && z.last && z.left == 0 && z.hi == z.hn && (!z.crc || z.tail)
}

func (z *zframe) Read(p []byte) (int, error) {
	if z.err != nil {
		return 0, z.err
	}
	if z.hi < z.hn {
		n := copy(p, z.hdr[z.hi:z.hn])
		z.hi += n
		return n, nil
	}
	if z.left > 0 {
		n, err := z.src.Read(p[:min(int64(len(p)), z.left)])
		z.left -= int64(n)
		switch {
		case errors.Is(err, io.EOF) && z.left > 0:
			err = z.fail(io.ErrUnexpectedEOF)
		case errors.Is(err, io.EOF):
			err = nil
		case err != nil:
			err = z.fail(err)
		}
		return n, err
	}
	if !z.in || z.done() {
		return 0, io.EOF
	}
	if z.last { // the checksum
		z.tail, z.left = true, 4
		return z.Read(p)
	}
	if _, err := io.ReadFull(z.src, z.hdr[:3]); err != nil {
		return 0, z.fail(short(err))
	}
	h := uint32(z.hdr[0]) | uint32(z.hdr[1])<<8 | uint32(z.hdr[2])<<16
	z.last = h&1 != 0
	switch size := int64(h >> 3); h >> 1 & 3 {
	case 0, 2: // raw, compressed; the decoder checks the size
		z.left = size
	case 1: // RLE: one byte
		z.left = 1
	default:
		return 0, z.fail(errors.New("reserved zstd block type"))
	}
	z.hi, z.hn = 0, 3
	return z.Read(p)
}

func skipBytes(r io.Reader, n int64) error { _, err := io.CopyN(io.Discard, r, n); return short(err) }
