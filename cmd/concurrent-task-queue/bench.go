package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/soroushneyestani/concurrent-task-queue-reference/queue"
)

type benchmarkOptions struct {
	workload  string
	admission string
	jobs      int
	workers   int
	capacity  int
	producers int
}

type latencyPercentiles struct {
	P50 int64 `json:"p50"`
	P95 int64 `json:"p95"`
	P99 int64 `json:"p99"`
}

type benchmarkReport struct {
	Workload            string             `json:"workload"`
	Admission           string             `json:"admission"`
	Jobs                int                `json:"jobs"`
	Workers             int                `json:"workers"`
	Capacity            int                `json:"capacity"`
	Producers           int                `json:"producers"`
	WarmupJobs          int                `json:"warmup_jobs"`
	ElapsedNS           int64              `json:"elapsed_ns"`
	SubmissionElapsedNS int64              `json:"submission_elapsed_ns"`
	SubmissionPerSecond float64            `json:"submission_per_second"`
	CompletionPerSecond float64            `json:"completion_per_second"`
	Accepted            uint64             `json:"accepted"`
	Rejected            uint64             `json:"rejected"`
	BackpressureWaits   uint64             `json:"backpressure_waits"`
	RetryCount          uint64             `json:"retry_count"`
	Succeeded           uint64             `json:"succeeded"`
	Failed              uint64             `json:"failed"`
	Cancelled           uint64             `json:"cancelled"`
	PeakReady           int                `json:"peak_ready"`
	PeakActive          int                `json:"peak_active"`
	PeakOutstanding     int                `json:"peak_outstanding"`
	SubmitLatencyNS     latencyPercentiles `json:"submit_latency_ns"`
	QueueWaitNS         latencyPercentiles `json:"queue_wait_ns"`
	ExecutionNS         latencyPercentiles `json:"execution_ns"`
	EndToEndNS          latencyPercentiles `json:"end_to_end_ns"`
	GoVersion           string             `json:"go_version"`
	GOOS                string             `json:"goos"`
	GOARCH              string             `json:"goarch"`
	GOMAXPROCS          int                `json:"gomaxprocs"`
}

type submissionSample struct {
	job     *queue.Job
	latency time.Duration
}

func runBenchmark(ctx context.Context, args []string, out, errOut io.Writer) int {
	flags := flag.NewFlagSet("concurrent-task-queue bench", flag.ContinueOnError)
	flags.SetOutput(errOut)
	var opts benchmarkOptions
	flags.StringVar(&opts.workload, "workload", "noop", "synthetic workload: noop, cpu, io, or mixed")
	flags.StringVar(&opts.admission, "admission", "wait", "capacity policy: wait or reject")
	flags.IntVar(&opts.jobs, "jobs", 1000, "submission attempts (1 to 100000)")
	flags.IntVar(&opts.workers, "workers", 4, "worker pool size (1 to 64)")
	flags.IntVar(&opts.capacity, "capacity", 64, "outstanding job capacity (1 to 65536)")
	flags.IntVar(&opts.producers, "producers", 4, "concurrent producers (1 to 64)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(errOut, "Unexpected positional arguments. Run concurrent-task-queue bench --help.")
		return 2
	}
	if err := opts.validate(); err != nil {
		fmt.Fprintln(errOut, err)
		return 2
	}
	report, err := benchmark(ctx, opts)
	return writeReport(report, err, out, errOut)
}

func (opts benchmarkOptions) validate() error {
	switch opts.workload {
	case "noop", "cpu", "io", "mixed":
	default:
		return fmt.Errorf("unsupported workload %q", opts.workload)
	}
	if opts.admission != "wait" && opts.admission != "reject" {
		return fmt.Errorf("unsupported admission policy %q", opts.admission)
	}
	for _, option := range []struct {
		name  string
		value int
		max   int
	}{
		{"jobs", opts.jobs, 100000}, {"workers", opts.workers, 64},
		{"capacity", opts.capacity, 65536}, {"producers", opts.producers, 64},
	} {
		if option.value < 1 || option.value > option.max {
			return fmt.Errorf("--%s must be between 1 and %d", option.name, option.max)
		}
	}
	return nil
}

func benchmark(parent context.Context, opts benchmarkOptions) (benchmarkReport, error) {
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return benchmarkReport{}, err
	}
	cfg := queue.DefaultConfig()
	cfg.Workers = opts.workers
	cfg.Capacity = opts.capacity
	cfg.Retry = queue.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}
	q, err := queue.New(cfg)
	if err != nil {
		return benchmarkReport{}, err
	}
	defer abortQueue(q)

	// Each producer owns a disjoint set of sample indices.
	samples := make([]submissionSample, opts.jobs)
	producerErrors := make(chan error, opts.producers)
	start := make(chan struct{})
	var producers sync.WaitGroup
	for producer := range opts.producers {
		producers.Go(func() {
			<-start
			for i := producer; i < len(samples); i += opts.producers {
				if err := ctx.Err(); err != nil {
					producerErrors <- err
					return
				}
				task := syntheticTask(opts.workload, i)
				began := time.Now()
				job, err := submitBenchmarkTask(ctx, q, opts.admission, task)
				samples[i] = submissionSample{job: job, latency: time.Since(began)}
				if err != nil && (opts.admission != "reject" || !errors.Is(err, queue.ErrFull)) {
					producerErrors <- err
					return
				}
			}
		})
	}
	started := time.Now()
	close(start)
	producers.Wait()
	submissionElapsed := time.Since(started)
	close(producerErrors)
	if err := <-producerErrors; err != nil {
		return benchmarkReport{}, fmt.Errorf("submit benchmark jobs: %w", err)
	}
	if err := q.Shutdown(ctx); err != nil {
		return benchmarkReport{}, fmt.Errorf("drain benchmark jobs: %w", err)
	}
	elapsed := time.Since(started)
	return summarize(opts, q.Stats(), samples, submissionElapsed, elapsed)
}

func submitBenchmarkTask(ctx context.Context, q *queue.Queue, admission string, task queue.Task) (*queue.Job, error) {
	if admission == "reject" {
		return q.TrySubmit(task)
	}
	return q.Submit(ctx, task)
}

func summarize(opts benchmarkOptions, stats queue.Stats, samples []submissionSample, submittedIn, completedIn time.Duration) (benchmarkReport, error) {
	submissions := make([]time.Duration, 0, len(samples))
	waits := make([]time.Duration, 0, int(stats.Accepted))
	executions := make([]time.Duration, 0, int(stats.Accepted))
	endToEnd := make([]time.Duration, 0, int(stats.Accepted))
	for _, sample := range samples {
		submissions = append(submissions, sample.latency)
		if sample.job == nil {
			continue
		}
		snapshot := sample.job.Snapshot()
		waits = append(waits, snapshot.StartedAt.Sub(snapshot.EnqueuedAt))
		executions = append(executions, snapshot.ExecutionTime)
		endToEnd = append(endToEnd, snapshot.FinishedAt.Sub(snapshot.EnqueuedAt))
	}
	terminal := stats.Succeeded + stats.Failed + stats.Cancelled
	if stats.Outstanding != 0 || stats.Ready != 0 || stats.Active != 0 || stats.Retrying != 0 ||
		stats.Accepted != uint64(len(waits)) || stats.Accepted+stats.Rejected != uint64(opts.jobs) || terminal != stats.Accepted {
		return benchmarkReport{}, errors.New("submission and terminal counters do not reconcile")
	}
	return benchmarkReport{
		Workload: opts.workload, Admission: opts.admission, Jobs: opts.jobs,
		Workers: opts.workers, Capacity: opts.capacity, Producers: opts.producers,
		ElapsedNS: completedIn.Nanoseconds(), SubmissionElapsedNS: submittedIn.Nanoseconds(),
		SubmissionPerSecond: rate(uint64(opts.jobs), submittedIn), CompletionPerSecond: rate(terminal, completedIn),
		Accepted: stats.Accepted, Rejected: stats.Rejected, BackpressureWaits: stats.BackpressureWaits,
		RetryCount: stats.Retries, Succeeded: stats.Succeeded, Failed: stats.Failed, Cancelled: stats.Cancelled,
		PeakReady: stats.PeakReady, PeakActive: stats.PeakActive, PeakOutstanding: stats.PeakOutstanding,
		SubmitLatencyNS: percentiles(submissions), QueueWaitNS: percentiles(waits),
		ExecutionNS: percentiles(executions), EndToEndNS: percentiles(endToEnd),
		GoVersion: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GOMAXPROCS: runtime.GOMAXPROCS(0),
	}, nil
}

func percentiles(samples []time.Duration) latencyPercentiles {
	if len(samples) == 0 {
		return latencyPercentiles{}
	}
	slices.Sort(samples)
	nearestRank := func(p int) int64 { return samples[(p*len(samples)+99)/100-1].Nanoseconds() }
	return latencyPercentiles{P50: nearestRank(50), P95: nearestRank(95), P99: nearestRank(99)}
}

func rate(count uint64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(count) / elapsed.Seconds()
}

var errPermanent = errors.New("synthetic permanent failure")

func syntheticTask(workload string, index int) queue.Task {
	switch workload {
	case "cpu":
		return queue.Task{Run: func(ctx context.Context) error {
			value := uint64(index + 1)
			for range 4096 {
				value ^= value << 13
				value ^= value >> 7
				value ^= value << 17
			}
			if value == 0 {
				return errors.New("invalid synthetic CPU result")
			}
			return ctx.Err()
		}}
	case "io":
		return queue.Task{Run: func(ctx context.Context) error {
			timer := time.NewTimer(time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
	case "mixed":
		if index%10 == 0 {
			return queue.Task{Run: func(context.Context) error { return errPermanent }}
		}
		if index%5 == 1 {
			return retryOnceTask()
		}
	}
	return queue.Task{Run: runNoop}
}

func runNoop(ctx context.Context) error { return ctx.Err() }
