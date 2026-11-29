package zstd

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"

	kz "github.com/klauspost/compress/zstd"
)

// ErrPatchBase identifies a patch with a different base dictionary ID.
var ErrPatchBase = errors.New("zstd: patch base does not match")

// EncodePatch encodes target as one checksummed zstd frame using base as a
// raw dictionary. It returns nil if their combined size exceeds the codec's
// maximum encoder window.
func EncodePatch(base, target []byte) []byte {
	window, ok := patchWindow(len(base), uint64(len(target)))
	if !ok {
		return nil
	}
	id := patchID(base)
	if len(target) == 0 {
		frame := make([]byte, patchHeaderSize, patchHeaderSize+7)
		writePatchHeader(frame, window, id, 0)
		// Last raw block of size zero, followed by the checksum of empty data.
		return append(frame, 1, 0, 0, 0x99, 0xe9, 0xd8, 0x51)
	}
	e, err := kz.NewWriter(nil, kz.WithEncoderLevel(kz.SpeedBestCompression), kz.WithEncoderConcurrency(1),
		kz.WithWindowSize(int(window)), kz.WithSingleSegment(false), kz.WithEncoderCRC(true),
		kz.WithEncoderDictRaw(id, base))
	if err != nil {
		panic(err) // window and dictionary length have been checked
	}
	defer func() { _ = e.Close() }()
	// EncodeAll describes just the target when choosing its frame window.
	// Give its blocks a header that declares the window used for matches,
	// including the base, and carries even a content size below 256 bytes.
	buf := e.EncodeAll(target, make([]byte, patchHeaderSize))
	var h kz.Header
	if err := h.Decode(buf[patchHeaderSize:]); err != nil {
		panic(err) // the encoder produced the frame
	}
	frame := buf[h.HeaderSize:]
	writePatchHeader(frame, window, id, uint32(len(target)))
	return frame
}

const patchHeaderSize = 14

func writePatchHeader(b []byte, window uint64, id, size uint32) {
	copy(b, "\x28\xb5\x2f\xfd\x87") // magic, four-byte FCS and dictionary ID, checksum
	b[5] = byte((bits.Len64(window) - 11) << 3)
	binary.LittleEndian.PutUint32(b[6:], id)
	binary.LittleEndian.PutUint32(b[10:], size)
}

func patchID(base []byte) uint32 {
	sum := sha256.Sum256(base)
	return max(binary.LittleEndian.Uint32(sum[:]), 1)
}

func patchWindow(base int, target uint64) (uint64, bool) {
	if base > kz.MaxWindowSize || target > uint64(kz.MaxWindowSize-base) {
		return 0, false
	}
	size := max(uint64(base)+target, kz.MinWindowSize)
	return uint64(1) << bits.Len64(size-1), true
}

// DecodePatch reads one patch frame for base. Its output limit uses the same
// rules as DecodeFile. A mismatched dictionary ID returns ErrPatchBase.
func DecodePatch(r io.Reader, base []byte, limit int64) ([]byte, error) {
	br := bufio.NewReader(r)
	h, err := patchHeader(br)
	if err != nil {
		return nil, err
	}
	id := patchID(base)
	if h.DictionaryID != id {
		return nil, ErrPatchBase
	}
	if limit == 0 {
		limit = DefaultFileLimit
	}
	if limit > 0 && h.FrameContentSize > uint64(limit) {
		return nil, ErrFileTooLarge
	}
	window, ok := patchWindow(len(base), h.FrameContentSize)
	if !ok || window != h.WindowSize {
		return nil, errors.New("zstd: patch window does not match base and content size")
	}

	frame := &patchFrameReader{br: br, left: h.HeaderSize}
	d, err := kz.NewReader(frame, kz.WithDecoderConcurrency(1), kz.WithDecoderDictRaw(id, base),
		kz.WithDecoderMaxWindow(window), kz.WithDecoderMaxMemory(window+uint64(len(base))))
	if err != nil {
		return nil, fmt.Errorf("zstd: %w", err)
	}
	defer d.Close()
	var content io.Reader = d
	if limit > 0 && limit < math.MaxInt64 {
		content = io.LimitReader(d, limit+1)
	}
	data, err := io.ReadAll(content)
	if err != nil {
		return nil, fmt.Errorf("zstd: %w", err)
	}
	if limit > 0 && int64(len(data)) > limit {
		return nil, ErrFileTooLarge
	}
	if !frame.done || frame.left != 0 || uint64(len(data)) != h.FrameContentSize {
		return nil, fmt.Errorf("zstd: patch frame: %w", io.ErrUnexpectedEOF)
	}
	if _, err := br.Peek(1); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("zstd: trailing data after patch frame")
		}
		return nil, fmt.Errorf("zstd: %w", err)
	}
	return data, nil
}

func patchHeader(r *bufio.Reader) (kz.Header, error) {
	b, err := r.Peek(kz.HeaderMaxSize)
	if err != nil && !errors.Is(err, io.EOF) {
		return kz.Header{}, fmt.Errorf("zstd: %w", err)
	}
	var h kz.Header
	if err := h.Decode(b); err != nil {
		return kz.Header{}, fmt.Errorf("zstd: patch header: %w", err)
	}
	if h.Skippable || h.SingleSegment || !h.HasFCS || !h.HasCheckSum {
		return kz.Header{}, errors.New("zstd: invalid patch header")
	}
	return h, nil
}

// patchFrameReader stops at the checksum of the first frame. DecodePatch can
// thereby refuse trailing frames without buffering compressed input.
type patchFrameReader struct {
	br   *bufio.Reader
	left int
	last bool
	done bool
}

func (r *patchFrameReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.left == 0 {
		switch {
		case r.done:
			return 0, io.EOF
		case r.last:
			r.left, r.done = 4, true
		default:
			b, err := r.br.Peek(3)
			if errors.Is(err, io.EOF) {
				return 0, io.ErrUnexpectedEOF
			}
			if err != nil {
				return 0, err
			}
			header := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
			size := header >> 3
			switch (header >> 1) & 3 {
			case 1: // run-length block stores one byte
				size = 1
			case 3:
				return 0, errors.New("zstd: invalid patch block type")
			}
			r.last = header&1 != 0
			r.left = 3 + size
		}
	}
	n, err := io.ReadFull(r.br, p[:min(len(p), r.left)])
	r.left -= n
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}
