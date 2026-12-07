# Changelog

## v0.1.0

- Add an in-process queue with fixed workers and configurable capacity.
- Provide blocking admission with a context and immediate rejection for full queues.
- Expose job snapshots, cancellation, capped retry, panic handling and shutdown.
- Include synthetic demonstration and saturation commands, deterministic tests and source verification.

The application targets local workload experiments and has memory-only state.
