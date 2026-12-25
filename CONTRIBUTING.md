# Contributing to LookupX

Thanks for helping. LookupX aims to be a fast, low-allocation fulltext and
lookup engine in Go — correctness and measured performance both matter.

## Ground rules

- **No silent wrong results.** A query that cannot be answered as asked must
  error or be documented, never quietly return empty/wrong hits.
- **Measure performance claims.** Hot-path changes need before/after
  `go test -bench . -benchmem -count=3` numbers (see [BENCHMARKS.md](BENCHMARKS.md)).
  No "faster than X" claim without a reproducible harness run.
- **First run is correctness.** Every documented command must work from a
  clean clone; `--help`/`version` must exit cleanly with no side effects;
  no command may silently overwrite user files.
- **No secrets or private data** in code, config, examples, benchmarks, or
  test fixtures. DSNs come from the environment.

## Development

```bash
go test ./...          # unit tests
make verify            # gofmt check + vet + tests + race detector
make example           # run examples/basic
make bench             # Go benchmarks (count=3; compare with benchstat)
```

- Format with `gofmt`; CI checks formatting, `go vet`, tests, and `-race` on
  Linux/macOS/Windows.
- New query/analyzer behavior needs tests, including edge cases (empty input,
  unicode, deleted/expired docs, multi-value fields).
- Parsers and decoders (query JSON, BCL config, segment/WAL formats, file
  upload) should get fuzz targets with seed corpora.
- Keep the public API documented: exported symbols need doc comments, and
  user-facing features need an example or a docs page.

## Pull requests

- One logical change per PR; describe behavior change, tests, and any
  benchmark impact.
- Update `CHANGELOG.md` under *Unreleased*.
- Note any on-disk format or API compatibility impact explicitly.

## Code of conduct

Participation is governed by [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
