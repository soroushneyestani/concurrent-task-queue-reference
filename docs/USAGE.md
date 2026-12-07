# API and command reference

## Configuration

| Field | Default | Accepted values |
| --- | ---: | --- |
| `Workers` | 4 | 1 through 64 |
| `Capacity` | 64 | 1 through 65,536 active admissions |
| `Retry.MaxAttempts` | 3 | 1 through 16, including the first attempt |
| `Retry.InitialDelay` | 10 ms | Positive and at most `MaxDelay` |
| `Retry.MaxDelay` | 100 ms | At most one minute |

Start with `queue.DefaultConfig()` and edit the fields relevant to the caller.

## Admission and observation

| Operation | Contract |
| --- | --- |
| `New(config)` | Validates settings and starts the queue. |
| `Submit(ctx, task)` | Waits for capacity or returns a cancellation, deadline or closed error. The context applies to admission. |
| `TrySubmit(task)` | Immediately returns `ErrFull` when all slots are reserved. A stopped queue returns `ErrClosed`. |
| `Snapshot()` | Consistent job state, stable ID, attempt count, error, timing and cancellation information. |
| `Wait(ctx)` | Waits for the terminal snapshot or for the waiter's context. Read the job's outcome from the returned snapshot. |
| `Cancel()` | Cancels a ready or delayed job or signals a running handler. Returns whether this call first requested cancellation before terminal completion. |
| `Stats()` | Consistent counters for ready, running, delayed and terminal work and high-water marks. |
| `Shutdown(ctx)` | Stops admitting and waits for accepted work and internal goroutines to drain. |
| `Abort(ctx)` | Stops admission, cancels remaining jobs and waits for exit. |

Workers own each admitted execution attempt. A handler can observe its execution context during cooperative cancellation. Finish waiting and shutting down with suitable deadlines. Retry classification is separate from task opt-in. The same task function can be called multiple times across retry attempts.

Dispatch marks a job running under the mutex before calling its handler. Cancellation accepted after dispatch uses the running-job policy. Producers waiting for a slot recheck capacity when notified. Admission has no fairness guarantee across concurrent callers. `Retries` counts scheduled retries and `Rejected` counts immediate full responses. `BackpressureWaits` counts each blocking submission that observes a full queue once.

## CLI

```sh
concurrent-task-queue demo
concurrent-task-queue bench --workload noop --jobs 1000 --workers 4 --capacity 32 --producers 8
concurrent-task-queue bench --workload io --jobs 1000 --workers 2 --capacity 4 --producers 4 --admission reject
```

`demo` reports a bounded workload and terminal job outcomes. `bench` exercises short synthetic no-op, CPU, I/O-like and mixed work. The default `wait` admission policy measures queue backpressure. `reject` records immediate full responses. Output uses JSON. Help and version use status 0, runtime errors use 1 and invalid arguments use 2. [Benchmark methodology](BENCHMARKS.md)
