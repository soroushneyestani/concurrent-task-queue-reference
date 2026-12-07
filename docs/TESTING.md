# Testing and verification

```sh
go test -count=3 ./...
go vet ./...
go test -race -count=3 ./...
python -B scripts/verify.py
```

Use Go 1.27.4. Native race testing on Linux and Windows requires CGO and a compatible C compiler. Windows requires the libraries supplied by a current mingw-w64 toolchain. [Go race detector requirements](https://go.dev/doc/articles/race_detector)

Run `python -B scripts/verify.py --race` to require both the ordinary and race suites and inspect the native verification receipt. `go test -count=1 -run '^TestStress' ./queue` runs the two stress scenarios alone. The tests reconcile job state and capacity. The race detector checks the executed schedules.

Tests use channel barriers and virtual timing to expose particular interleavings. Saturation tests admit 1,000 or more local jobs through fixed workers, reconcile outcomes and verify accounting at full capacity. Additional stress combines shutdown requests with blocked producers and cancellation. The benchmark command is independent of test timing.

Exact-source packages are produced from a clean Git commit. The packager verifies the file inventory, extracts to an unused directory, builds and tests that copy, and compares its native executable with the executable of the original checkout.

```sh
python -B scripts/release_source.py --commit <full-source-commit>
```

Compare SHA-256 values with the checksum manifest from the same package. Use `sha256sum -c SHA256SUMS.txt` on Linux or compare `Get-FileHash -Algorithm SHA256 <file>` on Windows. [Benchmark method](BENCHMARKS.md)
