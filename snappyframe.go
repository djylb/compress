package compress

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// snappyBlock is the framing format's largest chunk of uncompressed data.
const snappyBlock = 64 << 10

func (x *Codecs) getBuf() *[]byte {
	x.lent.Add(1)
	return x.bufs.Get().(*[]byte)
}

func (x *Codecs) putBuf(b *[]byte) {
	x.lent.Add(-1)
	x.bufs.Put(b)
}

var (
	snappyID = []byte{0xff, 0x06, 0x00, 0x00, 's', 'N', 'a', 'P', 'p', 'Y'} //nolint:gochecknoglobals // constant stream identifier chunk
	crcTable = crc32.MakeTable(crc32.Castagnoli)                            //nolint:gochecknoglobals // computed once, read-only
)

func maskCRC(c uint32) uint32 { return (c>>15 | c<<17) + 0xa282ead8 }

// writeSnappy writes p as chunks: compressed (unless that does not shrink
// a chunk) when an encoder slot is free and the direction compresses,
// else uncompressed (passthrough). Chunks are independent, so nothing
// outlives the Write. wmu held.
func (c *stream) writeSnappy(p []byte) error {
	if c.out.n == 0 {
		if _, err := c.out.Write(snappyID); err != nil {
			return err
		}
	}
	enc := !c.raw && c.x.acquire(c.lim)
	if enc {
		defer c.x.release()
	}
	bp := c.x.getBuf()
	defer c.x.putBuf(bp)
	b := *bp
	for len(p) > 0 {
		n := min(len(p), snappyBlock)
		var chunk []byte
		if enc {
			e := c.x.snappy.Encode(b[8:], p[:n])
			if len(e) < n {
				chunk = snappyChunk(b, 0x00, p[:n], len(e))
			}
		}
		if chunk == nil {
			chunk = snappyChunk(b, 0x01, p[:n], copy(b[8:], p[:n]))
		}
		if _, err := c.out.Write(chunk); err != nil {
			return err
		}
		if enc {
			c.judge(int64(n), int64(len(chunk)))
			enc = !c.raw
		}
		p = p[n:]
	}
	return nil
}

// snappyChunk completes the chunk whose data (of plain) is b[8:8+n]:
// type and length, then the masked CRC-32C of plain.
func snappyChunk(b []byte, typ byte, plain []byte, n int) []byte {
	l := n + 4
	b[0], b[1], b[2], b[3] = typ, byte(l), byte(l>>8), byte(l>>16)
	binary.LittleEndian.PutUint32(b[4:], maskCRC(crc32.Checksum(plain, crcTable)))
	return b[:8+n]
}

// snappyDec reads the snappy framing format chunk by chunk, holding a
// buffer only while a chunk's data is unread.
type snappyDec struct {
	x   *Codecs
	src io.Reader
	buf *[]byte
	out []byte // decoded data still to serve
}

func (d *snappyDec) release() {
	if d.buf != nil {
		d.x.putBuf(d.buf)
		d.buf, d.out = nil, nil
	}
}

func (d *snappyDec) Read(p []byte) (int, error) {
	for len(d.out) == 0 {
		d.release()
		if err := d.next(); err != nil {
			return 0, err
		}
	}
	n := copy(p, d.out)
	d.out = d.out[n:]
	if len(d.out) == 0 {
		d.release()
	}
	return n, nil
}

// next reads one chunk; io.EOF at a clean chunk boundary.
func (d *snappyDec) next() error {
	var h [4]byte
	if n, err := io.ReadFull(d.src, h[:]); err != nil {
		if n == 0 && err == io.EOF {
			return io.EOF
		}
		return short(err)
	}
	l := int(h[1]) | int(h[2])<<8 | int(h[3])<<16
	switch typ := h[0]; {
	case typ == 0xff:
		var id [6]byte
		if l != 6 {
			return errors.New("snappy: bad stream identifier")
		}
		if _, err := io.ReadFull(d.src, id[:]); err != nil {
			return short(err)
		}
		if string(id[:]) != "sNaPpY" {
			return errors.New("snappy: bad stream identifier")
		}
		return nil
	case typ >= 0x80: // skippable
		if n, _ := io.CopyN(io.Discard, d.src, int64(l)); n != int64(l) {
			return io.ErrUnexpectedEOF
		}
		return nil
	case typ > 0x01:
		return errors.New("snappy: reserved chunk type")
	case l < 4 || l-4 > d.x.snappy.MaxEncodedLen(snappyBlock):
		return errors.New("snappy: bad chunk length")
	}
	d.buf = d.x.getBuf()
	b := *d.buf
	body := b[len(b)-l:] // read at the end, decode to the front
	if _, err := io.ReadFull(d.src, body); err != nil {
		return short(err)
	}
	sum, data := binary.LittleEndian.Uint32(body), body[4:]
	if h[0] == 0x01 {
		if len(data) > snappyBlock {
			return errors.New("snappy: chunk too large")
		}
		d.out = data
	} else {
		if n, err := d.x.snappy.DecodedLen(data); err != nil || n > snappyBlock || n > len(b)-l {
			return errors.New("snappy: bad block")
		}
		out, err := d.x.snappy.Decode(b[:snappyBlock], data)
		if err != nil {
			return err
		}
		d.out = out
	}
	if maskCRC(crc32.Checksum(d.out, crcTable)) != sum {
		return errors.New("snappy: checksum mismatch")
	}
	return nil
}
