# Concurrent Task Queue

Concurrent Task Queue is a local Go library and command for running bounded background work. It limits accepted work, applies backpressure to producers, exposes job state and supports cooperative cancellation, bounded retry and orderly shutdown.

## Run a native release

Download the executable for your platform and its checksum manifest. Verify the SHA-256 entry before running. [Releases](https://github.com/soroushneyestani/concurrent-task-queue-reference/releases)

```sh
sha256sum concurrent-task-queue-linux-amd64
chmod +x concurrent-task-queue-linux-amd64
./concurrent-task-queue-linux-amd64 demo
```

```powershell
Get-FileHash -Algorithm SHA256 .\concurrent-task-queue-windows-amd64.exe
.\concurrent-task-queue-windows-amd64.exe demo
```

## Run the demonstration

Use Go 1.27.4. The command accepts synthetic workloads.

```sh
go run ./cmd/concurrent-task-queue --help
go run ./cmd/concurrent-task-queue --version
go run ./cmd/concurrent-task-queue demo
go run ./cmd/concurrent-task-queue bench --workload mixed --jobs 40 --workers 2 --capacity 4 --producers 2
```

For a native binary, build with `go build -trimpath -buildvcs=false -o bin/concurrent-task-queue ./cmd/concurrent-task-queue`. On Windows, use `bin/concurrent-task-queue.exe` and invoke it with PowerShell. See the [API and command reference](docs/USAGE.md).

## Use the library

```go
q, err := queue.New(queue.DefaultConfig())
if err != nil {
    return err
}
defer func() {
    cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
    defer cancel()
    _ = q.Abort(cleanup)
}()
job, err := q.Submit(ctx, queue.Task{Run: func(ctx context.Context) error {
    return ctx.Err()
}})
if err != nil {
    return err
}
snapshot, err := job.Wait(ctx)
if err != nil {
    return err
}
if err := q.Shutdown(ctx); err != nil {
    return err
}
return snapshot.Err
```

Import `github.com/soroushneyestani/concurrent-task-queue-reference/queue`, `context` and `time`. The caller owns task data and the queue's lifetime. Job errors are in snapshots and waiting errors are returned separately. Use an independent bounded shutdown context when the submission or request context can expire.

## Scope

Capacity includes ready, running and delayed retry jobs. Released jobs stop consuming capacity. Ready jobs are dispatched in FIFO order. Completion order depends on task duration and concurrency. The queue retains active jobs and callers hold any terminal job handles they need.

This version runs within one process. Process exit can lose jobs. Cancellation can request that a running handler stop, and the handler must cooperate. A retry can repeat application side effects. Stable job IDs and bounded attempts are local scheduling guarantees. [Supported guarantees](docs/ARCHITECTURE.md#supported-guarantees) · [Operational limits](docs/SECURITY.md)

## Verify

```sh
go test ./...
go vet ./...
go test -race -count=3 ./...
python -B scripts/verify.py
```

The race detector requires a supported platform and C toolchain. See the [documentation index](docs/README.md), [testing instructions](docs/TESTING.md), [benchmark method](docs/BENCHMARKS.md), [release notes](CHANGELOG.md), [MIT License](LICENSE) and [third-party notices](THIRD_PARTY_NOTICES.md).
