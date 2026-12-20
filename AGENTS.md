# AGENTS.md

- The repository has four Go modules: the root (core, standard library
  only), `zstd` and `snappy` (the engines), and `conformance` (tests that
  use the real engines). Run `GOWORK=off` with `./...` in each module's
  directory. For workspace checks, run `go work init . ./zstd ./snappy
  ./conformance` at the root and target `./...`, `./zstd/...`,
  `./snappy/...` and `./conformance/...`. Workspace files are local.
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
- Zero values of the limit fields in `Config` and `StreamLimits` mean the
  default and negative ones unlimited; keep that for new fields.
  `Config.DisableEncoding` disables all encoder slots and keeps decoding available.
- Tests must be deterministic and bounded: poll for conditions instead of
  sleeping, and no long runs.
- Loops that retry non-blocking calls (tests included) must yield, e.g. with
  `runtime.Gosched()`: js/wasm has no preemption.
- The README, docs and commits name no other project and quote no benchmark
  numbers.
- Commit subjects are short, English and imperative.
