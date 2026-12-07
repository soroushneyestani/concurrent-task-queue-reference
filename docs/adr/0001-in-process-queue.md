# ADR 0001 — In-process bounded queue

Accepted on 2026-12-07.

Use Go 1.27.4 and its standard library. The product brief requires a bounded local worker queue with cancellation, retry, observable states, deterministic tests and saturation evidence. It leaves the storage model open. An in-process queue keeps ownership, concurrency and shutdown visible. A durable PostgreSQL queue would add transactional claims, recovery and an external runtime without satisfying an additional acceptance criterion for this version.

Use a fixed worker pool, a FIFO ready queue and one scheduler for bounded retry delays. One mutex serializes ownership, admissions, job states, counters and shutdown. An admitted job reserves capacity through its final state, including retries. Run handlers outside the state mutex. Wait for state and capacity using change notifications and context-aware waits. The default contract supports graceful draining and explicit cancellation of queued and active work.

Go's contexts, timers and standard race detector fit this lifecycle. The test strategy uses deterministic synchronization and virtual time where useful. Go's runtime and standard library impose the Go BSD notices on bundled executables. No application module dependencies are needed. [Go race detector](https://go.dev/doc/articles/race_detector)

Celery 5.7 documents a broker-based task queue with acknowledged delivery, retry and optional result storage. This laboratory borrows the design questions of bounded execution, retry classification and observable results. It has a separate local API and no broker. It redistributes no Celery source, branding or assets. [Celery documentation](https://docs.celeryq.dev/en/stable/)
