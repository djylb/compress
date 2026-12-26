// Package compress compresses the bytes of ordered streams: it wraps a
// Stream (an ordered byte stream with a half-close and an abort) so that
// what is written to it is compressed and what is read from it is
// decompressed. The package is standard library only; the zstd and snappy
// codecs are engines plugged in through NewCodecs (github.com/djylb/compress/zstd
// and github.com/djylb/compress/snappy are ready-made ones), and the
// package supplies everything around them: the framing, the windows and
// limits, the negotiation helpers and the memory management.
//
// # Model
//
// A Codecs is the compression state of a process: the algorithms
// registered, the codec and buffer pools, and the count of encoders in use.
// Make one with NewCodecs and share it between all streams. Codecs.Wrap
// applies an algorithm to one stream. Each direction is compressed
// independently, so the two directions of a stream may even use frames of
// different windows, and the algorithm is chosen per stream: the peers
// exchange the algorithms they decompress (Codecs.Algs), and one end picks
// the algorithm of its stream with Codecs.Choose from what the peer offered.
// Algorithm numbers (Alg) are the ones the application's protocol puts on
// the wire.
//
// Every Write is flushed before it returns, as a zstd block or as snappy
// chunks, so a reader never waits for more input than the writer sent. zstd
// output is standard zstd: a stream is a sequence of frames any zstd
// decoder reads, and snappy output is the snappy framing format. Frames
// from other encoders are read too (skippable frames, single-segment
// frames, checksums), within the receive window.
//
// # Memory
//
// A zstd frame stays open while its stream is active. After its idle duration
// without writes, Codecs.RunSweeper ends the frame and returns its encoder to
// the pool. The receiver returns its decoder when it consumes the frame end.
// A snappy sender returns its chunk buffer after each write. A receiver
// keeps a partially read chunk until it delivers the remaining bytes or the
// stream is closed or cancelled. At most Config.Streams frames hold an
// encoder at once. The others send passthrough frames (stored blocks, a few
// bytes of overhead per block). A receiver bounds the window of the frames
// it accepts with StreamLimits.RecvWindow, which defaults to the window
// announced by Codecs.DeclaredWindow. The peer uses that announcement as
// StreamLimits.PeerWindow to bound sent frames. StreamLimits also bounds the
// decoded compression ratio and sets stream idle time. Config.Low prefers
// snappy, defaults to fewer encoder slots and limits the declared receive
// window to 64 KiB. LowMemory and MemLimit are advisory.
//
// # Passthrough
//
// A direction whose complete writes (snappy chunks) through the first
// 64 KiB boundary do not compress (at
// least 95% of the input) turns passthrough for good: already compressed or
// encrypted data costs no more CPU, and about 3 bytes per block on the
// wire. A direction that finds no free encoder slot sends passthrough
// frames for the time being and takes a slot when one frees. The decision is
// the sender's and a receiver reads either.
//
// # Errors
//
// Invalid, truncated, over-window or over-ratio input makes Read return an
// error wrapping ErrCorrupt, after the transport was cancelled with that
// error. Errors of the transport are passed through unchanged.
//
// After a failed compressed write, later calls of Write, CloseWrite and Close
// return that first error, and CloseWrite still ends the write direction.
// Close waits for pending writes; use Cancel when the peer stopped reading.
package compress
