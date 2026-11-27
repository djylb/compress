module github.com/djylb/compress/conformance

go 1.26

require (
	github.com/djylb/compress v0.0.0
	github.com/djylb/compress/snappy v0.0.0
	github.com/djylb/compress/zstd v0.0.0
	github.com/golang/snappy v1.0.0
	github.com/klauspost/compress v1.20.5
)

replace (
	github.com/djylb/compress => ../
	github.com/djylb/compress/snappy => ../snappy
	github.com/djylb/compress/zstd => ../zstd
)
