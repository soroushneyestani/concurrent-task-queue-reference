# Saturation benchmarks

The benchmark submits fixed synthetic work to the real queue. Select a workload, a finite job count, workers, queue capacity, producers and an admission policy.

```sh
go run ./cmd/concurrent-task-queue bench --workload noop --jobs 10000 --workers 4 --capacity 32 --producers 8
go run ./cmd/concurrent-task-queue bench --workload io --jobs 1000 --workers 2 --capacity 4 --producers 4 --admission reject
```

Measure paired workloads with identical configurations when comparing behavior. Record accepted and rejected work and completed outcomes, as completion throughput depends on which jobs reached execution. Timed distributions cover queue wait, execution, admission and end-to-end latency over reported samples. Keep per-run JSON when repeating a scenario. The documentation records platform, Go version, exact invocation and interpretation alongside the baseline.

## Pre-publication Windows baseline

Measured on 2026-12-07 on Windows NT 10.0.26300 amd64 with an Intel Core i5-13500H, Go 1.27.4 and GOMAXPROCS 16. The historical non-race binary used CGO disabled and `-mod=readonly -trimpath -buildvcs=false`. Its SHA-256 was `5ce7cae15b27fa3cbe56a034c4f5b5676d2d091e8e7f66cc488256de0ddb63b1`. This digest identifies the measured binary. Use the release checksum manifest for the current downloadable files. Every scenario ran three times in a fresh process with zero warm-up jobs. The table shows medians across the three runs and ranges where listed. [Raw per-run JSON](benchmarks/windows-baseline.json)

To reproduce a row, build the binary and invoke `bench --workload <name> --jobs <jobs> --workers <workers> --capacity <capacity> --producers 8 --admission <policy>`. No-op handlers return without work. The CPU workload does 4,096 deterministic operations per job. I/O-like jobs wait for a cooperative 1 ms timer. Mixed jobs include permanent failures and once-retry successes with a 1 ms backoff.

To run all profiles, pass the path of a local native executable to `python -B scripts/run_benchmarks.py <binary>`. The driver writes a new set of results to standard output. Add `--smoke` for one 32-job mixed run.

| Workload and policy | Jobs × workers / capacity | Completed jobs/s | Elapsed per run, ms | End-to-end p50 / p95 / p99, µs | Full waits or rejected per run |
| --- | ---: | ---: | ---: | --- | --- |
| No-op, wait | 15,000 × 1 / 32 | 866,892 | 17.16–18.22 | 0 / 515.6 / 528.0 | 2,909–3,098 waits |
| No-op, wait | 15,000 × 4 / 32 | 1,098,885 | 13.29–16.34 | 0 / 0 / 527.3 | 1,521–1,864 waits |
| No-op, wait | 15,000 × 8 / 32 | 1,109,738 | 13.16–13.57 | 0 / 0 / 522.5 | 1,090–1,291 waits |
| CPU, wait | 3,000 × 4 / 32 | 302,291 | 9.86–9.95 | 0 / 523.7 / 533.4 | 1,975–2,031 waits |
| I/O-like, wait | 1,000 × 4 / 16 | 2,552 | 390.79–392.75 | 6,327.7 / 6,476.7 / 6,557.4 | 928–932 waits |
| Mixed, wait | 1,000 × 4 / 16 | 48,543 | 17.56–21.92 | 0 / 1,694.4 / 1,748.2 | 311–366 waits |
| I/O-like, reject | 1,000 × 4 / 16 | 2,568 | 6.19–6.40 | 3,028.1 / 6,231.2 / 6,231.2 | 984 rejected |

Across 21 runs there were 153,000 offered submissions, 150,048 accepted jobs and 2,952 immediate capacity rejections. All accepted jobs reached a terminal state. Each mixed run recorded 100 expected permanent failures, 200 retry schedules and 900 successes. Each immediate-reject run accepted and executed only 16 of 1,000 submissions. Every run reached its reservation cap. The equal no-op profiles with 1, 4 and 8 workers isolate that configuration change on this host.

Completion throughput measures accepted terminal jobs over the timed interval, including drain. Submission throughput uses all attempts and their admission interval. Queue wait ends at first dispatch, execution time sums attempts and end-to-end time includes retry delays. Latency uses nearest-rank percentiles. Several short intervals had equal clock readings. Zeros in the JSON record indicate elapsed time below useful resolution, including the admission-only interval in all three reject runs.

The driver and queue share one process. CPU utilization and peak memory were outside this baseline. The operating system's timer, workload and host contention affect the results. CI uses bounded functional smokes without absolute performance thresholds.
