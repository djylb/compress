package zstd

import (
	"errors"
	"fmt"
	"io"

	kz "github.com/klauspost/compress/zstd"
)

// Whole-file zstd: a file is compressed once as a single frame and decoded
// straight from a reader. Unlike the stream engine it is not pooled: a file
// is encoded once and decoded rarely.

// FileWindow is the largest window of a whole-file frame: EncodeFile writes
// at most this window and DecodeFile refuses a larger one, so a receiver's
// decoder memory is bounded by it and not by the sender.
const FileWindow = 8 << 20

// EncodeFile is b as one zstd frame (content size and checksum in it).
func EncodeFile(b []byte) []byte {
	e, err := kz.NewWriter(nil, kz.WithEncoderLevel(kz.SpeedBetterCompression), kz.WithEncoderConcurrency(1),
		kz.WithWindowSize(FileWindow), kz.WithEncoderCRC(true))
	if err != nil {
		panic(err) // the options are constant and valid
	}
	defer func() { _ = e.Close() }()
	return e.EncodeAll(b, make([]byte, 0, len(b)/3+64))
}

// ErrFileTooLarge is a decoded file past the caller's bound.
var ErrFileTooLarge = errors.New("zstd: decoded file too large")

// DecodeFile decodes the zstd frames read from r, at most limit bytes of
// content (larger: ErrFileTooLarge, nothing kept). A malformed or truncated
// input, or a window past FileWindow, is an error.
func DecodeFile(r io.Reader, limit int64) ([]byte, error) {
	// The memory bound is only a guard for the decoder (it is also its
	// smallest window): the content bound is checked on what is read.
	d, err := kz.NewReader(r, kz.WithDecoderConcurrency(1), kz.WithDecoderMaxWindow(FileWindow),
		kz.WithDecoderMaxMemory(uint64(max(limit, kz.MinWindowSize))))
	if err != nil {
		return nil, err
	}
	defer d.Close()
	b, err := io.ReadAll(io.LimitReader(d, limit+1))
	switch {
	case errors.Is(err, kz.ErrDecoderSizeExceeded):
		return nil, ErrFileTooLarge
	case err != nil:
		return nil, fmt.Errorf("zstd: %w", err)
	case int64(len(b)) > limit:
		return nil, ErrFileTooLarge
	}
	return b, nil
}
