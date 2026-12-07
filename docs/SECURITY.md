# Resource and failure boundaries

Run the queue inside a process with trusted handler code. The bundled command creates synthetic tasks locally and has no network listener or input for shell commands. Callers remain responsible for task code, data access, payload sizes and error handling. Keep sensitive task data out of errors and telemetry.

The active reservation limit counts ready, running and delayed jobs. The library limits worker goroutines and retry attempts. A deadline on a blocked admission bounds that caller's wait. Applications control the number of producer goroutines and any memory held by retained closures or completed job handles. The reservation limit bounds the job count.

Cancellation of a running job depends on the handler checking its context and returning. Running work can have observed side effects when a cancellation is accepted. Retry can repeat side effects. Use explicit retry classification with idempotent handlers or an external transactional boundary as needed. Panic recovery handles ordinary task panics. Process exit and handlers that fail to return remain outside the managed lifecycle.

The queue needs workers to finish active work before its shutdown completes. A task waiting for the same queue to drain would wait for itself. Submitting into a full queue from one of its handlers can also block. Use a separate coordinator or admission with a deadline for such flows.

Work and state are in memory. Restart recovery and durable delivery require a different persistence contract. A local benchmark describes the tested workload and machine. Native race and stress tests exercise selected schedules and resource limits.
