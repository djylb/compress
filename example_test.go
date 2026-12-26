package compress_test

import (
	"fmt"
	"net"

	"github.com/djylb/compress"
)

// storedSnappy is a toy block codec that stores blocks unchanged. Real
// programs register the engines of github.com/djylb/compress/zstd and
// github.com/djylb/compress/snappy instead.
type storedSnappy struct{}

func (storedSnappy) MaxEncodedLen(n int) int              { return n }
func (storedSnappy) Encode(dst, src []byte) []byte        { return append(dst[:0], src...) }
func (storedSnappy) DecodedLen(block []byte) (int, error) { return len(block), nil }
func (storedSnappy) Decode(dst, block []byte) ([]byte, error) {
	return append(dst[:0], block...), nil
}

// tcpStream makes a TCP connection a compress.Stream. Read, Write, Close and
// CloseWrite are already there.
type tcpStream struct{ *net.TCPConn }

// Cancel resets the connection, so that the peer sees an abort and not an end
// of the data.
func (s tcpStream) Cancel(error) {
	_ = s.SetLinger(0)
	_ = s.Close()
}

// A TCP connection needs one more method to be compressed.
func ExampleStream() {
	var stream any = tcpStream{}
	_, ok := stream.(compress.Stream)
	fmt.Println(ok)
	// Output: true
}

// The two endpoints exchange the algorithms they can decompress. Common
// intersects several offers, and Codecs.Choose picks one for a stream.
func ExampleCodecs_Choose() {
	codecs, err := compress.NewCodecs(compress.Config{}, compress.NewSnappy(storedSnappy{}))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(codecs.Algs())

	// The peer offers zstd first and snappy second; only snappy is shared.
	peer := []compress.Alg{compress.Zstd, compress.Snappy}
	fmt.Println(codecs.Choose(nil, peer))
	fmt.Println(codecs.Choose([]compress.Alg{compress.Zstd}, peer))
	// Output:
	// [snappy]
	// snappy
	// none
}

// Common keeps the algorithms every offer contains, in the order of the
// first offer.
func ExampleCommon() {
	a := []compress.Alg{compress.Zstd, compress.Snappy}
	b := []compress.Alg{compress.Snappy, compress.Zstd}
	c := []compress.Alg{compress.Snappy}
	fmt.Println(compress.Common(a, b))
	fmt.Println(compress.Common(a, b, c))
	// Output:
	// [zstd snappy]
	// [snappy]
}
