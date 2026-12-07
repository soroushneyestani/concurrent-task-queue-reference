# Architecture

The `queue` package owns admission, state, task execution and shutdown. It starts a fixed number of workers and one retry scheduler. The command submits known local tasks to the library. Source packaging and native verification live in `scripts`.

## Capacity and ownership

A successful admission reserves one slot until the job first becomes terminal. Under the state mutex:

```text
ready + active + retrying = outstanding
outstanding <= configured capacity
active <= configured workers
accepted = outstanding + succeeded + failed + cancelled
```

The ready queue preserves dequeue order. With multiple workers, a later job can finish first. A retry keeps its job ID and capacity reservation. When the retry becomes due it joins the ready queue again. A job contributes to a single state count at a time. Completed jobs leave the queue's active data structures and remain inspectable through retained handles.

## Supported guarantees

| Area | Provided | Outside the contract |
| --- | --- | --- |
| Admission | A shared capacity limit across queued, running and delayed jobs. Blocking `Submit` observes its context and `TrySubmit` reports `ErrFull` immediately. | Fair wake-up or successful admission in producer arrival order. |
| Assignment | Initially admitted jobs enter the ready queue at its tail. Workers assign ready jobs from its head. | FIFO completion across workers and continuous retention of historical results. |
| Cancellation | One final outcome per job handle. A running job keeps its worker and reservation until its handler exits. | Forced termination of arbitrary code. |
| Retry | Stable job identity and bounded attempts, only for a marked transient error from a `RetrySafe` handler. | Exactly-once execution, side-effect deduplication and broker acknowledgments. |
| Lifecycle | Graceful drain, explicit abort and ordinary handler panic recovery. | Restart recovery, durable delivery and distributed workers. |

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Running
    Queued --> Cancelled
    Running --> Succeeded
    Running --> Failed
    Running --> Cancelled
    Running --> RetryWait
    RetryWait --> Queued
    RetryWait --> Cancelled
    Succeeded --> [*]
    Failed --> [*]
    Cancelled --> [*]
```

Admission, cancellation, dispatch and outcome commit are serialized by the same state mutex. A job may report `Running` with cancellation requested until its handler exits. If cancellation is accepted before the worker records a terminal outcome, cancellation wins. Success, failure or cancellation becomes immutable once committed. State changes and capacity notifications wake waiting callers without letting them rely on an outdated snapshot.

Workers invoke tasks outside the state mutex. A task may return a permanent error or mark a transient error with `Retryable`. A job opts into retry with `RetrySafe`. The scheduler handles bounded exponential backoff so workers can accept ready jobs while a retry waits. A recovered handler panic becomes a terminal error and the worker remains available. The runtime cannot interrupt arbitrary Go code safely.

## Stopping

Graceful shutdown closes admission and drains accepted work, including scheduled retries. An explicit abort cancels ready and delayed jobs and requests cancellation of running handlers. Both calls wait for worker and scheduler exit up to the caller's context deadline. A waiting call can time out while the queue continues its existing shutdown mode. Abort can escalate a drain.

See the [API reference](USAGE.md), [limits](SECURITY.md) and [architecture decision](adr/0001-in-process-queue.md).
