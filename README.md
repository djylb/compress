# compress

Compression for ordered byte streams. `compress.Codecs.Wrap` takes a stream
(a reader and writer with a half-close and an abort) and returns one that
compresses what is written and decompresses what is read, with zstd or
snappy, each direction on its own. Every `Write` is flushed before it
returns, and the memory of idle streams is bounded: an idle stream holds no
codec state. The core is standard library only; each codec is an engine in
a module of its own.

```sh
go get github.com/djylb/compress
go get github.com/djylb/compress/zstd    # zstd engine, built on klauspost/compress
go get github.com/djylb/compress/snappy  # snappy engine, built on klauspost/compress
```

## Usage

Make one `Codecs` per process and share it between all streams:

```go
codecs, err := compress.NewCodecs(compress.LowMemory(totalMemory),
	zstd.Algorithm(), snappy.Algorithm())
if err != nil {
	return err
}

// Exchange offers in your handshake: send codecs.Algs() (the algorithms
// this end can decompress, most preferred first) and read the peer's.
alg := codecs.Choose(configured, peerAlgs) // configured may be nil
limits := compress.Limits{PeerWindow: peerDeclaredWindow}

s, err := codecs.Wrap(stream, alg, nil, limits) // None returns stream itself
```

`stream` is any `compress.Stream`:

```go
type Stream interface {
	io.Reader
	io.Writer
	Close() error
	CloseWrite() error      // FIN: ends the write direction
	Cancel(cause error)     // abort both directions
}
```

Bytes that were already read from the transport before the wrap are passed
as `prefix` and decoded first. Invalid, truncated, over-window or over-ratio
input makes `Read` return an error that wraps `compress.ErrCorrupt`, after
the transport was cancelled with that error; transport errors pass through
unchanged.

## Negotiation

`Algs` lists what a `Codecs` can decompress, in its order of preference
(the order of registration; with the low-memory mode, the lean algorithm,
snappy, first). `Choose(want, peer)` picks the algorithm of a stream: the
first of `want` that both sides support, or, with `want` empty, the first
lean algorithm of the peer's offer in the low-memory mode and otherwise the
peer's first supported one; `None` when nothing is common. `Common`
intersects several offers. The numbers `Zstd` (1) and `Snappy` (2) are the
ones for your protocol to carry.

zstd output is standard zstd (a sequence of frames, no checksum, no content
size) and snappy output is the snappy framing format, so other
implementations can read them. Frames from other encoders are read as well:
skippable frames, single-segment frames and checksums are handled.

## Limits and sweeping

`Limits` is passed to `Wrap` (and to `Available`, `DeclaredWindow`,
`Sweep` and `SweepPeriod`). A zero field takes its default, a negative one
means unlimited.

| Field        | Meaning                                                              | Default                    |
|--------------|----------------------------------------------------------------------|----------------------------|
| `MaxWindow`  | bounds the receive window to declare (`DeclaredWindow`)               | 8 MiB, 64 KiB in low mode  |
| `MaxRatio`   | output beyond 16 MiB + input × ratio is an error                      | 4096                       |
| `SendWindow` | zstd window sent; unlimited is the peer's declaration                 | 64 KiB                     |
| `Streams`    | frames holding an encoder at once                                     | 256, 32 in low mode        |
| `Idle`       | time without writes before a zstd frame ends; unlimited never ends it | 1 s                        |
| `PeerWindow` | the window the peer declared; bounds every frame sent                 | none                       |
| `RecvWindow` | the window this end declared: the hard limit of frames received       | `DeclaredWindow`           |

A window is declared to the peer once per session (`DeclaredWindow`), and
the peer passes it as its `PeerWindow`; the receiver enforces it exactly on
every frame it reads.

A zstd frame stays open while its stream writes. To end idle frames, run
one loop per process, not one goroutine per stream:

```go
for {
	time.Sleep(compress.SweepPeriod(limits))
	codecs.Sweep(func(f func()) { go f() }, limits)
}
```

`Sweep` advances a generation counter and ends the frames of the streams
that wrote nothing for two generations, so a frame ends after an idle time
in [`Idle`, 1.5 × `Idle`). Ending a frame writes to the stream, which may
wait for flow control, so each end is handed to the `spawn` function (nil
runs it in `Sweep`). `Sweep` also resets the streams whose received frame
got no new bytes for 3 × `Idle` while their reader waited, so a peer cannot
pin a decoder with a frame it never ends.

## Memory

- Idle streams hold nothing: the sender returns its encoder to a pool when
  the frame ends, the receiver returns its decoder at the frame end, and
  snappy holds nothing between writes. Pools are keyed by window size.
- At most `Streams` frames hold an encoder. The others send passthrough
  frames (stored zstd blocks, a few bytes per block, or uncompressed snappy
  chunks) until a slot is free. `Available` tells whether a new stream may
  take a slot now; `Stats` returns the encoders, open frames, receiving
  streams and buffers out of the pool.
- Adaptive skip: if the first 64 KiB a direction sends through the encoder
  compress to 95% or more of their size, the direction is passthrough for
  good. Receivers read passthrough frames like any others.
- The low-memory mode (`NewCodecs(true, ...)`) prefers the lean algorithm,
  defaults to fewer encoders and declares a 64 KiB window. `LowMemory(total)`
  tells whether a machine with that much memory (0 = unknown) is below
  `LowMemoryTotal` (1 GiB), and `MemLimit(total)` suggests a soft memory
  limit for it (`MemLimitPercent` of the total).

## Engines

The core frames the data and manages windows, limits and pools; an engine
only compresses. The interfaces are small:

```go
type ZstdEngine interface {
	NewEncoder(window uint64) (ZstdEncoder, error) // fastest level, no checksum
	NewDecoder(maxWindow uint64) (ZstdDecoder, error)
}

type ZstdEncoder interface { // reusable: Reset starts a new frame
	io.Writer
	Reset(w io.Writer)
	Flush() error // ends a block: what was written so far is decodable
	Close() error // ends the frame
}

type ZstdDecoder interface { // over exactly one frame
	io.Reader
	Reset(r io.Reader) error
}

type SnappyEngine interface { // blocks of at most 64 KiB
	MaxEncodedLen(n int) int
	Encode(dst, src []byte) []byte
	DecodedLen(block []byte) (int, error)
	Decode(dst, block []byte) ([]byte, error)
}
```

Register an engine with `compress.NewZstd(engine)` or
`compress.NewSnappy(engine)` and pass the result to `NewCodecs`. The modules
`github.com/djylb/compress/zstd` and `github.com/djylb/compress/snappy`
provide engines built on `github.com/klauspost/compress`; the zstd module
also has `EncodeFile` and `DecodeFile` for whole files (one frame, content
size and checksum, a bounded decoder window and output).

## Layout and tests

The repository is four modules joined by a `go.work`: the core (standard
library only, checked by `deps_test.go`, tested with fake engines), the two
engine modules, and `conformance`, whose tests run the real engines and
check interoperability with other zstd and snappy implementations. Run the
tests of each module from its directory inside the workspace.

## License

Apache-2.0
