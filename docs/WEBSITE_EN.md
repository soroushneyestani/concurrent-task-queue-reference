# Concurrent Task Queue

Concurrent Task Queue is a local Go library and command I built to examine what happens when work arrives faster than workers can finish it. It makes admission, job execution, retries and shutdown observable through one concrete queue.

Each admitted job reserves capacity through its final outcome. The reservation covers waiting, running and delayed retry work, so a failed attempt cannot transfer its memory cost to an unbounded retry queue. A caller can wait for admission with a context or ask for an immediate full response. Workers take ready jobs in FIFO order. Completion can arrive in a different order because jobs run concurrently. [Queue architecture](ARCHITECTURE.md)

The queue serializes decisions about ownership, cancellation and terminal state under one lock. Handlers execute outside that lock. A running task receives a cancellation signal and releases its slot when it returns. A separate scheduler calculates bounded retry delays for an explicitly retry-safe task with a classified error. Stable IDs identify multiple attempts as one job. Applications that perform side effects remain responsible for idempotency. [API and failure model](USAGE.md)

The demonstration makes overload repeatable by filling the queue while a worker is held at a barrier. The benchmark drives the same queue with no-op, CPU, timer and mixed workloads. The test suite combines deterministic concurrency checks and bounded saturation to verify accounting, retry and shutdown. Timing results describe the synthetic process and the host on which they were measured. [Testing](TESTING.md) · [Benchmark method and results](BENCHMARKS.md)

The implementation uses only the Go standard library and runs within a single process. It is a useful reference for local concurrency decisions. Durable delivery and crash recovery require a separate persistence model. [Quickstart](../README.md) · [GitHub Releases](https://github.com/soroushneyestani/concurrent-task-queue-reference/releases)
