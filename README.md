# compress

**Compress a connection between two of your programs: write to it as before, and
fewer bytes go over the network.**

Use it when

- your client and server exchange many small JSON messages over one long
  connection, and each has to arrive at once;
- a tunnel or proxy carries many streams, some of text and some already
  compressed, and must not run out of memory;
- the other side is not trusted, so a few bytes that unpack to gigabytes must not
  hurt you.

It is not for web servers, where browsers negotiate compression over HTTP, and
both ends have to use it. To compress a file or a single block, a plain zstd or
gzip library is simpler. Do not compress secrets together with text that an
attacker can choose, since the size gives away what is in it.

What sets it apart from a compressing writer around the connection:

| | Compressing writer | compress |
| --- | --- | --- |
| A small message | Stays in the buffer until you flush | Every `Write` is readable on the other side |
| 10,000 idle connections | 10,000 encoders in memory | Idle ones give their encoder back; the number in use is limited |
| Data that does not shrink | Costs CPU all the same | Noticed after 64 KiB and then passed through |
| Hostile input | Up to you | Limits for window and ratio, on by default |
| End of data and abort | Often lost | Both reach the other side as before |

zstd compresses better, snappy needs less memory. Both write their standard
formats. The core uses only the standard library, and each algorithm is a module
of its own.

```sh
go get github.com/djylb/compress
go get github.com/djylb/compress/zstd
go get github.com/djylb/compress/snappy
```

Requires Go 1.27.

## Compress a stream

`a` and `b` are the two ends of a connection.

```go
codecs, err := compress.NewCodecs(compress.Config{}, zstd.Algorithm())
if err != nil {
	fmt.Println(err)
	return
}
// Normally the peers exchange Algs in their handshake.
alg := codecs.Choose(nil, codecs.Algs())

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
```

What you write to `ca` comes out of `cb`, and the other way round. Make one
`Codecs` for the whole program.

A stream needs `Read`, `Write`, `Close`, `CloseWrite` and `Cancel`. For TCP, add
the last one:

```go
type tcpStream struct{ *net.TCPConn }

func (s tcpStream) Cancel(error) {
	_ = s.SetLinger(0)
	_ = s.Close()
}
```

## Good to know

- Start `go codecs.RunSweeper(ctx, func(f func()) { go f() })` once. Without it,
  idle streams keep their encoder.
- Agree on the algorithm before you wrap: each side sends its `Algs`, one side
  calls `Choose` and tells the other. `None` leaves the stream as it is.
- If you read bytes of the stream during the handshake, pass them to `Wrap` as
  the prefix.
- Send `DeclaredWindow` to the other side if the two may be configured
  differently. It goes into `StreamLimits.PeerWindow` there.
- On a machine with little memory set `Config.Low`.

The [`zstd`](https://pkg.go.dev/github.com/djylb/compress/zstd) module also packs
whole files and makes patches between two versions of a file. See the [API
reference](https://pkg.go.dev/github.com/djylb/compress) for the rest.

## License

[Apache-2.0](LICENSE)
