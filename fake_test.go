package compress

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
)

// fakeZstd is a ZstdEngine that writes valid zstd frames made of stored
// blocks only: a raw block for ordinary data, an RLE block for a flush
// that holds one repeated byte. It honours the window (a block is at most
// min(window, 128 KiB)), so the tests exercise the framing, the windows and
// the pools without a real compressor.
type fakeZstd struct {
	encErr, decErr   error // returned by NewEncoder and NewDecoder
	encoders, decods atomic.Int64
}

var errFakeEngine = errors.New("fake engine failure")

func (f *fakeZstd) NewEncoder(window uint64) (ZstdEncoder, error) {
	if f.encErr != nil {
		return nil, f.encErr
	}
	if window < minWindow || window > maxDeclaredWindow || window&(window-1) != 0 {
		return nil, fmt.Errorf("fake zstd: window %d", window)
	}
	f.encoders.Add(1)
	return &fakeEnc{window: window}, nil
}

func (f *fakeZstd) NewDecoder(uint64) (ZstdDecoder, error) {
	if f.decErr != nil {
		return nil, f.decErr
	}
	f.decods.Add(1)
	return &fakeDec{}, nil
}

type fakeEnc struct {
	w       io.Writer
	buf     []byte
	window  uint64
	started bool
}

func (e *fakeEnc) Write(p []byte) (int, error) {
	e.buf = append(e.buf, p...)
	return len(p), nil
}

func (e *fakeEnc) Reset(w io.Writer) {
	e.w, e.buf, e.started = w, e.buf[:0], false
}

// Flush ends a block (several when the data exceeds the window) with one
// write to the transport.
func (e *fakeEnc) Flush() error {
	if len(e.buf) == 0 {
		return nil
	}
	return e.emit(false)
}

// Close writes what is buffered and the last, empty block.
func (e *fakeEnc) Close() error { return e.emit(true) }

func (e *fakeEnc) emit(last bool) error {
	var out []byte
	if !e.started {
		out = append(out, zstdMagic...)
		out = append(out, 0x00, windowDesc(e.window))
		e.started = true
	}
	most := int(min(e.window, 128<<10))
	for len(e.buf) > 0 {
		n := min(len(e.buf), most)
		chunk := e.buf[:n]
		e.buf = e.buf[n:]
		if n > 1 && repeated(chunk) {
			h := uint32(n)<<3 | 1<<1 // RLE block, not last
			out = append(out, byte(h), byte(h>>8), byte(h>>16), chunk[0])
			continue
		}
		h := uint32(n) << 3 // raw block, not last
		out = append(out, byte(h), byte(h>>8), byte(h>>16))
		out = append(out, chunk...)
	}
	if last {
		out = append(out, zstdRawEnd...)
	}
	_, err := e.w.Write(out)
	return err
}

func repeated(b []byte) bool { return bytes.Count(b, b[:1]) == len(b) }

// fakeDec decodes the frames fakeEnc writes (and the single-segment frames
// of the tiny passthrough path): raw and RLE blocks.
type fakeDec struct {
	r     io.Reader
	err   error
	left  int  // data bytes of the current raw block
	rle   int  // bytes of the current RLE block still to give
	val   byte // the repeated byte
	head  bool // the frame header was read
	last  bool // the current block is the last
	crc   bool // a checksum follows
	ended bool
}

func (d *fakeDec) Reset(r io.Reader) error {
	*d = fakeDec{r: r}
	return nil
}

func (d *fakeDec) fail(err error) (int, error) {
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	d.err = err
	return 0, err
}

func (d *fakeDec) Read(p []byte) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	if !d.head {
		if err := d.header(); err != nil {
			return d.fail(err)
		}
	}
	for {
		switch {
		case d.rle > 0:
			n := min(len(p), d.rle)
			p[0] = d.val
			for k := 1; k < n; k *= 2 {
				copy(p[k:n], p[:k])
			}
			d.rle -= n
			return n, nil
		case d.left > 0:
			n, err := d.r.Read(p[:min(len(p), d.left)])
			d.left -= n
			if err != nil && (n == 0 || !errors.Is(err, io.EOF)) {
				return d.fail(err)
			}
			return n, nil
		case d.ended:
			return 0, io.EOF
		case d.last:
			if d.crc {
				var sum [4]byte
				if _, err := io.ReadFull(d.r, sum[:]); err != nil {
					return d.fail(err)
				}
			}
			d.ended = true
			continue
		}
		var h [3]byte
		if _, err := io.ReadFull(d.r, h[:]); err != nil {
			return d.fail(err)
		}
		v := uint32(h[0]) | uint32(h[1])<<8 | uint32(h[2])<<16
		d.last = v&1 != 0
		switch size := int(v >> 3); v >> 1 & 3 {
		case 0:
			d.left = size
		case 1:
			var b [1]byte
			if _, err := io.ReadFull(d.r, b[:]); err != nil {
				return d.fail(err)
			}
			d.rle, d.val = size, b[0]
		default:
			return d.fail(errors.New("fake zstd: compressed block"))
		}
	}
}

// header reads the frame header (the sizes follow the frame format).
func (d *fakeDec) header() error {
	var h [5]byte
	if _, err := io.ReadFull(d.r, h[:]); err != nil {
		return err
	}
	if string(h[:4]) != string(zstdMagic) {
		return errors.New("fake zstd: magic")
	}
	fhd := h[4]
	n := [4]int{0, 1, 2, 4}[fhd&3] + [4]int{0, 2, 4, 8}[fhd>>6]
	if fhd&0x20 == 0 {
		n++ // window descriptor
	} else if fhd>>6 == 0 {
		n++ // one-byte content size
	}
	if _, err := io.CopyN(io.Discard, d.r, int64(n)); err != nil {
		return err
	}
	d.head, d.crc = true, fhd&4 != 0
	return nil
}

// fakeSnappy is a SnappyEngine whose blocks are literals, and for a run of
// one repeated byte a literal and overlapping copies.
type fakeSnappy struct{}

func (fakeSnappy) MaxEncodedLen(n int) int { return n + 6 + 4*(n>>16) }

func (fakeSnappy) Encode(dst, src []byte) []byte {
	out := binary.AppendUvarint(dst[:0], uint64(len(src)))
	if len(src) > 1 && repeated(src) {
		out = append(out, 0x00, src[0]) // literal of one byte
		for n := len(src) - 1; n > 0; {
			l := min(n, 64)
			out = append(out, byte(l-1)<<2|2, 1, 0) // copy of l bytes at offset 1
			n -= l
		}
		return out
	}
	for rest := src; len(rest) > 0; {
		l := min(len(rest), 1<<16)
		switch v := l - 1; {
		case v < 60:
			out = append(out, byte(v)<<2)
		case v < 1<<8:
			out = append(out, 60<<2, byte(v))
		default:
			out = append(out, 61<<2, byte(v), byte(v>>8))
		}
		out = append(out, rest[:l]...)
		rest = rest[l:]
	}
	return out
}

func (fakeSnappy) DecodedLen(block []byte) (int, error) {
	n, k := binary.Uvarint(block)
	if k <= 0 || n > 1<<31 {
		return 0, errors.New("fake snappy: bad length")
	}
	return int(n), nil
}

func (f fakeSnappy) Decode(dst, block []byte) ([]byte, error) {
	want, err := f.DecodedLen(block)
	if err != nil {
		return nil, err
	}
	_, k := binary.Uvarint(block)
	block = block[k:]
	out := dst[:0]
	bad := errors.New("fake snappy: corrupt block")
	for len(block) > 0 {
		tag := block[0]
		block = block[1:]
		switch tag & 3 {
		case 0: // literal
			l := int(tag>>2) + 1
			if extra := l - 60; extra > 0 { // 1 to 4 length bytes
				if len(block) < extra {
					return nil, bad
				}
				l = 1
				for i := range extra {
					l += int(block[i]) << (8 * i)
				}
				block = block[extra:]
			}
			if len(block) < l {
				return nil, bad
			}
			out = append(out, block[:l]...)
			block = block[l:]
		case 1, 2: // copy with a one or two byte offset
			var l, off int
			if tag&3 == 1 {
				if len(block) < 1 {
					return nil, bad
				}
				l, off = 4+int(tag>>2&7), int(tag>>5)<<8|int(block[0])
				block = block[1:]
			} else {
				if len(block) < 2 {
					return nil, bad
				}
				l, off = int(tag>>2)+1, int(binary.LittleEndian.Uint16(block))
				block = block[2:]
			}
			if off == 0 || off > len(out) {
				return nil, bad
			}
			for start := len(out) - off; l > 0; { // an overlapping copy doubles
				n := min(l, len(out)-start)
				out = append(out, out[start:start+n]...)
				l -= n
			}
		default:
			return nil, bad
		}
	}
	if len(out) != want {
		return nil, bad
	}
	return out, nil
}
