// Package snappy provides the standard Snappy block engine.
package snappy

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/djylb/compress"
	"github.com/klauspost/compress/s2"
	codec "github.com/klauspost/compress/snappy"
)

// Engine implements compress.SnappyEngine.
type Engine struct{}

var _ compress.SnappyEngine = Engine{}

// MaxEncodedLen is the largest encoding of n bytes.
func (Engine) MaxEncodedLen(n int) int { return s2.MaxEncodedLen(n) }

// Encode encodes src as a snappy block into dst.
func (Engine) Encode(dst, src []byte) []byte { return s2.EncodeSnappy(dst, src) }

// DecodedLen is the length of the data a block decodes to.
func (Engine) DecodedLen(block []byte) (int, error) {
	n, _, err := blockHeader(block)
	return n, err
}

// Decode decodes a standard Snappy block into dst.
func (Engine) Decode(dst, block []byte) ([]byte, error) {
	n, header, err := blockHeader(block)
	if err != nil {
		return nil, err
	}
	body := block[header:]
	if !validBlock(body, n) {
		return nil, codec.ErrCorrupt
	}
	// The previous decoder accepted padded length headers, but the
	// compatibility decoder requires them to fit in five bytes.
	if header > binary.MaxVarintLen32 {
		block = binary.AppendUvarint(make([]byte, 0, len(block)), uint64(n))
		block = append(block, body...)
	}
	return codec.Decode(slices.Clip(dst), block)
}

func blockHeader(block []byte) (int, int, error) {
	n, header := binary.Uvarint(block)
	if header <= 0 || n > math.MaxUint32 {
		return 0, 0, codec.ErrCorrupt
	}
	if n > math.MaxInt {
		return 0, 0, codec.ErrTooLarge
	}
	return int(n), header, nil
}

// validBlock checks the standard block grammar before calling the
// compatibility decoder, which also accepts S2's repeat-offset extension.
func validBlock(body []byte, size int) bool {
	var written uint64
	total := uint64(size)
	for len(body) > 0 {
		tag := body[0]
		body = body[1:]
		length := uint64(tag>>2) + 1

		var offset uint64
		switch tag & 3 {
		case 0:
			if length > 60 {
				width := int(length) - 60
				if len(body) < width {
					return false
				}
				var literal uint64
				for i, b := range body[:width] {
					literal |= uint64(b) << (8 * i)
				}
				body = body[width:]
				length = literal + 1
			}
			if length > uint64(len(body)) {
				return false
			}
			body = body[length:]
		case 1:
			if len(body) < 1 {
				return false
			}
			length = 4 + uint64(tag>>2&7)
			offset = uint64(tag&0xe0)<<3 | uint64(body[0])
			body = body[1:]
		case 2:
			if len(body) < 2 {
				return false
			}
			offset = uint64(binary.LittleEndian.Uint16(body))
			body = body[2:]
		case 3:
			if len(body) < 4 {
				return false
			}
			offset = uint64(binary.LittleEndian.Uint32(body))
			body = body[4:]
		}
		if tag&3 != 0 && (offset == 0 || offset > written) {
			return false
		}
		if length > total-written {
			return false
		}
		written += length
	}
	return written == total
}

// Algorithm is the snappy algorithm for compress.NewCodecs.
func Algorithm() compress.Algorithm { return compress.NewSnappy(Engine{}) }
