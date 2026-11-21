# AGENTS.md

- The repository is four Go modules joined by `go.work`: the root (core, standard
  library only), `zstd`, `snappy` (the engines) and `conformance` (tests
  that need the real engines). Run every command through the workspace
  (from the root, with `./...`, `./zstd/...`, `./snappy/...`,
  `./conformance/...`); the nested modules do not require the root, so
  without the workspace they do not build. Keep `go.work` committed.
- Before you finish, `gofmt -l .` must print nothing and `go vet`,
  `go test -race -count=1` and `GOOS=js GOARCH=wasm go vet` (root module)
  must pass for every module. Give every test run a `-timeout`.
- The root module is standard library only, also for tests;
  `deps_test.go` checks it. Codecs come in through the `ZstdEngine` and
  `SnappyEngine` interfaces and live in the engine modules. The core tests
  use fake engines (`fake_test.go`), the conformance tests the real ones.
- The wire format is fixed: a change to what the encoders write or the
  decoders accept needs a reason and a test with another implementation
  (the `conformance` interop tests).
- Zero values of the exported `Limits` fields mean the default and negative
  ones unlimited; keep that for new fields.
- Tests must be deterministic and bounded: poll for conditions instead of
  sleeping, and no long runs.
- Loops that retry non-blocking calls (tests included) must yield, e.g. with
  `runtime.Gosched()`: js/wasm has no preemption.
- The README, docs and commits name no other project and quote no benchmark
  numbers.
- Commit subjects are short, English and imperative.
