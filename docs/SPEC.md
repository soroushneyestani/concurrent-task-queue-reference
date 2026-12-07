# Concurrent Task Queue product requirements

Run synthetic work locally with a configurable worker pool, a finite admission bound and inspectable outcomes. A usable library exposes a job handle at submission. A demonstration and benchmark command exercise the same queue.

## Requirements and proof

| Requirement | Verification target |
| --- | --- |
| Bounded admissions and ready order | Hold one active worker with a barrier. Fill the remaining capacity, observe rejection or blocked admission, then verify release of a slot and FIFO dequeue. Verify total ready, running and delayed jobs stay within capacity under contention. |
| Concurrent producers and workers | Reconcile accepted IDs and terminal outcomes under several producers, saturated workers, mixed failures and simultaneous cancellation and shutdown. Repeat under the race detector. |
| Job lifecycle | Observe queued, running, delayed retry, succeeded, failed and cancelled. Reconcile one terminal state per accepted job and stable identity across attempts. |
| Cancellation | Exercise blocked admission, queued jobs, retry delay and a running task. Verify synchronous ordering at cancellation/completion boundaries and that a terminal snapshot holds its outcome. |
| Bounded retries | Check classification, explicit retry-safe opt-in, attempt exhaustion, delay cap and cancellation while delayed. A panic produces a terminal task failure and permits later work to run. |
| Shutdown | Verify refusal of new work, wakeup of blocked producers, draining of accepted and delayed work, abort, waiter deadlines and repeated shutdown. |
| Saturation baseline | Measure no-op, CPU, I/O-like and mixed work with explicit producer, worker and capacity settings. Report throughput, latency distributions, queue depth, retries, rejection and limits. |
| Reproducible distribution | Verify formatting, tests, static checks and native CLI runs on Linux and Windows, secret and dependency scans, and a clean extracted-source build from exact candidate bytes. |

Use a finite memory-only queue. Process termination can lose buffered and active work. A retry can repeat handler side effects; use retry-safe work and explicitly classified transient errors. The queue performs no external task execution and has no network listener.
