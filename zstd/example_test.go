package zstd_test

import (
	"bytes"
	"fmt"
	"io"

	"github.com/djylb/compress"
	"github.com/djylb/compress/zstd"
)

// pipeEnd is one end of an in-memory compress.Stream pair.
type pipeEnd struct {
	*io.PipeReader
	*io.PipeWriter
}

func (p pipeEnd) Close() error      { _ = p.PipeWriter.Close(); return p.PipeReader.Close() }
func (p pipeEnd) CloseWrite() error { return p.PipeWriter.Close() }
func (p pipeEnd) Cancel(cause error) {
	_ = p.PipeWriter.CloseWithError(cause)
	_ = p.PipeReader.CloseWithError(cause)
}

func pipePair() (compress.Stream, compress.Stream) {
	ar, bw := io.Pipe()
	br, aw := io.Pipe()
	return pipeEnd{ar, aw}, pipeEnd{br, bw}
}

// Wrap a stream so that what is written is compressed with zstd and what is
// read is decompressed. Both ends use one algorithm number.
func Example() {
	codecs, err := compress.NewCodecs(compress.Config{}, zstd.Algorithm())
	if err != nil {
		fmt.Println(err)
		return
	}
	// Normally the peers exchange Algs in their handshake.
	alg := codecs.Choose(nil, codecs.Algs())

	a, b := pipePair()
	ca, err := codecs.Wrap(a, alg, nil, compress.StreamLimits{})
	if err != nil {
		fmt.Println(err)
		return
	}
	cb, err := codecs.Wrap(b, alg, nil, compress.StreamLimits{})
	if err != nil {
		fmt.Println(err)
		return
	}

	msg := bytes.Repeat([]byte("hello, zstd stream. "), 100)
	go func() {
		_, _ = ca.Write(msg)
		_ = ca.Close()
	}()
	got, err := io.ReadAll(cb)
	_ = cb.Close()
	fmt.Println(alg, err, bytes.Equal(got, msg))
	// Output: zstd <nil> true
}

// EncodeFile and DecodeFile handle a whole file as one frame with a content
// size and a checksum.
func ExampleDecodeFile() {
	data := bytes.Repeat([]byte("whole file content\n"), 1000)
	frame := zstd.EncodeFile(data)

	got, err := zstd.DecodeFile(bytes.NewReader(frame), 0)
	fmt.Println(err, bytes.Equal(got, data), len(frame) < len(data))

	// A limit below the content size refuses the file.
	_, err = zstd.DecodeFile(bytes.NewReader(frame), 100)
	fmt.Println(err)
	// Output:
	// <nil> true true
	// zstd: decoded file too large
}
