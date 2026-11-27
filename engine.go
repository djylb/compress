package compress

import (
	"fmt"
	"io"
)

// Alg is the number of an algorithm on the wire; None (0) is no
// compression. Zstd and Snappy are the two this package frames. The
// application's protocol defines any reserved numbers and extension ranges.
type Alg uint64

// The algorithms. Their numbers are the ones the peers exchange, so the
// application's protocol must use the same ones. Numbers other than these
// are unknown to this package: Common keeps them, Codecs.Supported refuses
// them.
const (
	None   Alg = 0
	Zstd   Alg = 1
	Snappy Alg = 2
)

// String is the algorithm's name.
func (a Alg) String() string {
	switch a {
	case None:
		return "none"
	case Zstd:
		return "zstd"
	case Snappy:
		return "snappy"
	}
	return fmt.Sprintf("alg(%d)", uint64(a))
}

// ZstdEncoder is a reusable zstd stream encoder of frames without a content
// size or checksum, whose window is at most the one it was made for. Write
// buffers, Flush ends the current block and writes what it holds so the
// bytes so far are decodable, Close ends the frame (a last block) and
// leaves the encoder to be Reset; Reset starts a new frame on w, dropping
// whatever the previous frame held (nil: drop the writer). The package
// never calls an encoder from two goroutines at once.
type ZstdEncoder interface {
	io.Writer
	Reset(w io.Writer)
	Flush() error
	Close() error
}

// ZstdDecoder is a reusable zstd stream decoder over exactly one frame (the
// package hands it a reader that ends at the frame's end). Reset starts on
// r (nil: drop the reader). Reset must defer all input reads to Read.
// A Reset error reports local initialization failure.
type ZstdDecoder interface {
	io.Reader
	Reset(r io.Reader) error
}

// ZstdEngine supplies the zstd codecs; the package does the framing,
// windows and pooling around them. Factory methods may be called concurrently.
type ZstdEngine interface {
	// NewEncoder returns an encoder for frames of the given window, a
	// power of two from 1 KiB to 512 MiB: fastest level, one goroutine,
	// no checksum, the least memory it can.
	NewEncoder(window uint64) (ZstdEncoder, error)
	// NewDecoder returns a decoder refusing frames with a window above
	// maxWindow, one goroutine, the least memory it can.
	NewDecoder(maxWindow uint64) (ZstdDecoder, error)
}

// SnappyEngine supplies the snappy block codec; the package does the
// framing format (chunks, checksums) around it. Blocks are at most 64 KiB
// of data. All engine methods may be called concurrently.
type SnappyEngine interface {
	// MaxEncodedLen is the largest encoding of n bytes.
	MaxEncodedLen(n int) int
	// Encode encodes src as one snappy block into dst, which holds at
	// least MaxEncodedLen(len(src)) bytes, and returns the block.
	Encode(dst, src []byte) []byte
	// DecodedLen is the length of the data a block decodes to.
	DecodedLen(block []byte) (int, error)
	// Decode decodes a block into dst, which holds DecodedLen bytes at
	// least, and returns the data.
	Decode(dst, block []byte) ([]byte, error)
}

// Algorithm is an algorithm with the engine that implements it, as
// NewCodecs registers it. Build one with NewZstd or NewSnappy, usually
// through the Algorithm functions of the engine packages
// (github.com/djylb/compress/zstd and github.com/djylb/compress/snappy).
type Algorithm struct {
	zstd   ZstdEngine
	snappy SnappyEngine
	id     Alg
}

// NewZstd returns the zstd algorithm (number Zstd) implemented by e.
func NewZstd(e ZstdEngine) Algorithm { return Algorithm{id: Zstd, zstd: e} }

// NewSnappy returns the snappy algorithm (number Snappy) implemented by e.
// The low-memory mode prefers Snappy because its sender releases the chunk
// buffer after each write.
func NewSnappy(e SnappyEngine) Algorithm { return Algorithm{id: Snappy, snappy: e} }

// ID is the algorithm's number.
func (a Algorithm) ID() Alg { return a.id }
