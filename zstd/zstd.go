// Package zstd is the zstd engine of github.com/djylb/compress, built on
// github.com/klauspost/compress/zstd, and the whole-file zstd helpers.
package zstd

import (
	"github.com/djylb/compress"
	kz "github.com/klauspost/compress/zstd"
)

// Engine implements compress.ZstdEngine.
type Engine struct{}

var _ compress.ZstdEngine = Engine{}

// NewEncoder returns a stream encoder of the given window: fastest level,
// one goroutine, no checksum, lowest memory.
func (Engine) NewEncoder(window uint64) (compress.ZstdEncoder, error) {
	e, err := kz.NewWriter(nil, kz.WithEncoderConcurrency(1), kz.WithWindowSize(int(window)),
		kz.WithLowerEncoderMem(true), kz.WithEncoderLevel(kz.SpeedFastest), kz.WithEncoderCRC(false))
	if err != nil {
		return nil, err
	}
	return e, nil
}

// NewDecoder returns a stream decoder refusing windows above maxWindow.
func (Engine) NewDecoder(maxWindow uint64) (compress.ZstdDecoder, error) {
	d, err := kz.NewReader(nil, kz.WithDecoderConcurrency(1), kz.WithDecoderLowmem(true),
		kz.WithDecoderMaxWindow(maxWindow))
	if err != nil {
		return nil, err
	}
	return d, nil
}

// Algorithm is the zstd algorithm for compress.NewCodecs.
func Algorithm() compress.Algorithm { return compress.NewZstd(Engine{}) }
