// Package snappy is the snappy engine of github.com/djylb/compress, built
// on the snappy-compatible block codec of github.com/klauspost/compress/s2.
package snappy

import (
	"github.com/djylb/compress"
	"github.com/klauspost/compress/s2"
)

// Engine implements compress.SnappyEngine.
type Engine struct{}

var _ compress.SnappyEngine = Engine{}

// MaxEncodedLen is the largest encoding of n bytes.
func (Engine) MaxEncodedLen(n int) int { return s2.MaxEncodedLen(n) }

// Encode encodes src as a snappy block into dst.
func (Engine) Encode(dst, src []byte) []byte { return s2.EncodeSnappy(dst, src) }

// DecodedLen is the length of the data a block decodes to.
func (Engine) DecodedLen(block []byte) (int, error) { return s2.DecodedLen(block) }

// Decode decodes a block into dst.
func (Engine) Decode(dst, block []byte) ([]byte, error) { return s2.Decode(dst, block) }

// Algorithm is the snappy algorithm for compress.NewCodecs.
func Algorithm() compress.Algorithm { return compress.NewSnappy(Engine{}) }
