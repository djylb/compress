package zstd

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"

	kz "github.com/klauspost/compress/zstd"
)

// Whole-file zstd: a file is compressed once as a single frame and decoded
// straight from a reader. Unlike the stream engine it is not pooled: a file
// is encoded once and decoded rarely.

// FileWindow is the largest window of a whole-file frame: EncodeFile writes
// at most this window and DecodeFile refuses a larger one, so a receiver's
// decoder memory is bounded by it and not by the sender.
const FileWindow = 8 << 20

// DefaultFileLimit is the decoded content limit in bytes used by DecodeFile
// when its limit is zero.
const DefaultFileLimit = 64 << 20

// EncodeFile is b as one zstd frame (content size and checksum in it).
func EncodeFile(b []byte) []byte {
	if len(b) == 0 {
		// Single segment, zero content size, last empty raw block and the low 32 bits of XXH64(empty).
		return []byte{0x28, 0xb5, 0x2f, 0xfd, 0x24, 0, 1, 0, 0, 0x99, 0xe9, 0xd8, 0x51}
	}
	e, err := kz.NewWriter(nil, kz.WithEncoderLevel(kz.SpeedBetterCompression), kz.WithEncoderConcurrency(1),
		kz.WithWindowSize(FileWindow), kz.WithEncoderCRC(true), kz.WithSingleSegment(len(b) <= FileWindow))
	if err != nil {
		panic(err) // the options are constant and valid
	}
	defer func() { _ = e.Close() }()
	return e.EncodeAll(b, make([]byte, 0, len(b)/3+64))
}

// ErrFileTooLarge is a decoded file past the caller's bound.
var ErrFileTooLarge = errors.New("zstd: decoded file too large")

// DecodeFile decodes the zstd frames read from r, at most limit bytes of
// content. Zero uses DefaultFileLimit and a negative limit allows unlimited
// output. Exceeding the content limit returns ErrFileTooLarge and no content.
// Malformed or truncated input and windows past FileWindow are errors at
// any limit.
func DecodeFile(r io.Reader, limit int64) ([]byte, error) {
	if limit == 0 {
		limit = DefaultFileLimit
	}
	// The memory bound is only a guard for the decoder (it is also its
	// smallest window): the content bound is checked on what is read.
	br := bufio.NewReader(r)
	if _, err := br.Peek(1); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	d, err := kz.NewReader(br, kz.WithDecoderConcurrency(1), kz.WithDecoderMaxWindow(FileWindow),
		kz.WithDecoderMaxMemory(FileWindow))
	if err != nil {
		return nil, err
	}
	defer d.Close()
	var content io.Reader = d
	if limit > 0 && limit < math.MaxInt64 {
		content = io.LimitReader(d, limit+1)
	}
	b, err := io.ReadAll(content)
	switch {
	case err != nil:
		return nil, fmt.Errorf("zstd: %w", err)
	case limit > 0 && int64(len(b)) > limit:
		return nil, ErrFileTooLarge
	}
	return b, nil
}
