package queue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestConfigurationLimits(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Config)
	}{
		{"workers below minimum", func(c *Config) { c.Workers = 0 }},
		{"workers above maximum", func(c *Config) { c.Workers = 65 }},
		{"capacity below minimum", func(c *Config) { c.Capacity = 0 }},
		{"capacity above maximum", func(c *Config) { c.Capacity = 65_537 }},
		{"no attempts", func(c *Config) { c.Retry.MaxAttempts = 0 }},
		{"too many attempts", func(c *Config) { c.Retry.MaxAttempts = 17 }},
		{"no delay", func(c *Config) { c.Retry.InitialDelay = 0 }},
		{"initial exceeds cap", func(c *Config) { c.Retry.InitialDelay = c.Retry.MaxDelay + time.Nanosecond }},
		{"cap exceeds limit", func(c *Config) { c.Retry.MaxDelay = time.Minute + time.Nanosecond }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tt.edit(&cfg)
			if q, err := New(cfg); q != nil || !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("New(%+v) returned %v, %v", cfg, q, err)
			}
		})
	}
	for _, cfg := range []Config{
		{Workers: 1, Capacity: 1, Retry: RetryPolicy{1, time.Nanosecond, time.Nanosecond}},
		{Workers: 64, Capacity: 65_536, Retry: RetryPolicy{16, time.Minute, time.Minute}},
		DefaultConfig(),
	} {
		q := newQueueForTest(t, cfg)
		if got := q.Stats(); got != (Stats{}) {
			t.Errorf("initial Stats = %+v", got)
		}
	}
}

func TestFIFOAndTerminalSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers, cfg.Capacity = 1, 4
		q := newQueueForTest(t, cfg)
		release := make(chan struct{})
		var order []int
		jobs := make([]*Job, 0, cfg.Capacity)
		for i := range cfg.Capacity {
			job := tryQueueJob(t, q, Task{Run: func(ctx context.Context) error {
				if i == 0 {
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				order = append(order, i)
				return nil
			}})
			jobs = append(jobs, job)
		}
		synctest.Wait()
		stats := q.Stats()
		if stats.Active != 1 || stats.Ready != 3 || stats.Outstanding != 4 || stats.PeakOutstanding != 4 {
			t.Fatalf("saturated queue = %+v", stats)
		}
		for i, job := range jobs {
			s := job.Snapshot()
			wantState, wantAttempts := Queued, 0
			if i == 0 {
				wantState, wantAttempts = Running, 1
			}
			if s.ID != uint64(i+1) || s.State != wantState || s.Attempts != wantAttempts {
				t.Fatalf("before drain: job %d snapshot = %+v", i, s)
			}
			if s.State.Terminal() || !s.FinishedAt.IsZero() {
				t.Fatalf("nonterminal job has terminal fields: %+v", s)
			}
		}
		close(release)
		for _, job := range jobs {
			s := waitQueueJob(t, job, Succeeded)
			if s.Err != nil || s.Attempts != 1 || s.EnqueuedAt.IsZero() ||
				s.StartedAt.Before(s.EnqueuedAt) || s.FinishedAt.Before(s.StartedAt) || job.Cancel() {
				t.Fatalf("invalid successful snapshot = %+v", s)
			}
		}
		if !slices.Equal(order, []int{0, 1, 2, 3}) {
			t.Fatalf("one-worker ready order = %v", order)
		}
		if got := q.Stats(); got.Succeeded != 4 || got.Accepted != 4 ||
			got.PeakActive != 1 || got.Outstanding != 0 {
			t.Fatalf("after drain: %+v", got)
		}
	})
}

func TestBoundedAdmissionAndDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Capacity = 1
		q := newQueueForTest(t, cfg)
		active := tryQueueJob(t, q, Task{Run: waitForQueueCancellation})
		synctest.Wait()
		task := Task{Run: noQueueWork}
		if _, err := q.TrySubmit(task); !errors.Is(err, ErrFull) {
			t.Fatalf("TrySubmit on full queue = %v", err)
		}
		if _, err := q.TrySubmit(Task{}); !errors.Is(err, ErrInvalidTask) {
			t.Fatalf("TrySubmit without handler = %v", err)
		}
		if _, err := q.Submit(t.Context(), Task{}); !errors.Is(err, ErrInvalidTask) {
			t.Fatalf("Submit without handler = %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancelled := submitQueueJob(q, ctx, task)
		synctest.Wait()
		expectQueueSubmitBlocked(t, cancelled)
		cancel()
		if result := <-cancelled; !errors.Is(result.err, context.Canceled) || result.job != nil {
			t.Errorf("cancelled submission = %+v", result)
		}

		ctx, cancel = context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		timed := submitQueueJob(q, ctx, task)
		synctest.Wait()
		expectQueueSubmitBlocked(t, timed)
		if result := <-timed; !errors.Is(result.err, context.DeadlineExceeded) || result.job != nil {
			t.Errorf("expired submission = %+v", result)
		}

		pending := submitQueueJob(q, t.Context(), task)
		synctest.Wait()
		expectQueueSubmitBlocked(t, pending)
		if !active.Cancel() {
			t.Fatal("cancellation was rejected")
		}
		result := <-pending
		if result.err != nil {
			t.Fatal(result.err)
		}
		waitQueueJob(t, active, Cancelled)
		waitQueueJob(t, result.job, Succeeded)
		stats := q.Stats()
		if stats.Accepted != 2 || stats.Rejected != 1 || stats.BackpressureWaits != 3 ||
			stats.PeakOutstanding != 1 || stats.PeakActive != 1 {
			t.Fatalf("admission counters = %+v", stats)
		}
	})
}

func TestSubmissionContextOnlyControlsAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newQueueForTest(t, DefaultConfig())
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		if job, err := q.Submit(cancelled, Task{Run: noQueueWork}); job != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("submit with an ended context = %v, %v", job, err)
		}
		accepted, cancel := context.WithCancel(t.Context())
		release := make(chan struct{})
		job, err := q.Submit(accepted, Task{Run: func(ctx context.Context) error {
			select {
			case <-release:
				return ctx.Err()
			case <-ctx.Done():
				return ctx.Err()
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		synctest.Wait()
		if s := job.Snapshot(); s.State != Running || s.CancelRequested {
			t.Fatalf("admitted task must survive submission cancellation: %+v", s)
		}
		if s, err := job.Wait(cancelled); s != (Snapshot{}) || !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled wait = %+v, %v", s, err)
		}
		wait, cancelWait := context.WithTimeout(t.Context(), 2*time.Millisecond)
		defer cancelWait()
		if _, err := job.Wait(wait); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired wait = %v", err)
		}
		close(release)
		waitQueueJob(t, job, Succeeded)
		if s, err := job.Wait(cancelled); s.State != Succeeded || err != nil {
			t.Fatalf("already terminal result should win over ended wait: %+v, %v", s, err)
		}
	})
}

func TestCancelQueuedAndRunningJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers, cfg.Capacity = 1, 2
		q := newQueueForTest(t, cfg)
		cancelled := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		active := tryQueueJob(t, q, Task{Run: func(ctx context.Context) error {
			<-ctx.Done()
			close(cancelled)
			<-release
			return nil
		}})
		synctest.Wait()
		queuedCalls := 0
		queued := tryQueueJob(t, q, Task{Run: func(context.Context) error {
			queuedCalls++
			return nil
		}})
		if !queued.Cancel() || queued.Cancel() {
			t.Fatal("queued cancellation must be idempotent")
		}
		s := waitQueueJob(t, queued, Cancelled)
		if s.Attempts != 0 || !s.StartedAt.IsZero() || !errors.Is(s.Err, context.Canceled) {
			t.Fatalf("queued cancellation snapshot = %+v", s)
		}
		if !active.Cancel() || active.Cancel() {
			t.Fatal("active cancellation must be idempotent")
		}
		<-cancelled
		if s := active.Snapshot(); s.State != Running || !s.CancelRequested || s.State.Terminal() {
			t.Fatalf("active attempt still owns a slot: %+v", s)
		}
		if stats := q.Stats(); stats.Active != 1 || stats.Outstanding != 1 || stats.Cancelled != 1 {
			t.Fatalf("capacity accounting during cancellation = %+v", stats)
		}
		t.Cleanup(func() {
			s := waitQueueJob(t, active, Cancelled)
			if !errors.Is(s.Err, context.Canceled) || s.Attempts != 1 || queuedCalls != 0 {
				t.Errorf("cancelled active result = %+v, cancelled ready handler calls = %d", s, queuedCalls)
			}
		})
	})
}

func TestBoundedBackoffAndWorkDuringDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers, cfg.Capacity = 1, 2
		cfg.Retry = RetryPolicy{3, 4 * time.Millisecond, 6 * time.Millisecond}
		q := newQueueForTest(t, cfg)
		transient := errors.New("temporary result")
		var attempts []time.Time
		job := tryQueueJob(t, q, Task{RetrySafe: true, Run: func(context.Context) error {
			attempts = append(attempts, time.Now())
			if len(attempts) < 3 {
				return fmt.Errorf("wrapped: %w", Retryable(transient))
			}
			return nil
		}})
		synctest.Wait()
		initial := job.Snapshot()
		if initial.State != RetryWait || initial.Attempts != 1 || initial.Err != nil {
			t.Fatalf("first failed attempt = %+v", initial)
		}
		stats := q.Stats()
		if stats.Active != 0 || stats.Ready != 0 || stats.Outstanding != 1 || stats.Retrying != 1 {
			t.Fatalf("retry slot must be reserved without occupying worker: %+v", stats)
		}
		independent := tryQueueJob(t, q, Task{Run: noQueueWork})
		unrelated := waitQueueJob(t, independent, Succeeded)
		s := waitQueueJob(t, job, Succeeded)
		if s.ID != initial.ID || s.Attempts != 3 || len(attempts) != 3 {
			t.Fatalf("terminal job = %+v, attempts = %v", s, attempts)
		}
		if attempts[1].Sub(attempts[0]) != 4*time.Millisecond ||
			attempts[2].Sub(attempts[1]) != 6*time.Millisecond ||
			!unrelated.FinishedAt.Before(attempts[1]) {
			t.Fatalf("backoff timing = %v, independent = %+v", attempts, unrelated)
		}
		if stats := q.Stats(); stats.Retries != 2 || stats.Succeeded != 2 || stats.Outstanding != 0 {
			t.Fatalf("after retries: %+v", stats)
		}
	})
}

func TestEqualRetryDeadlinesAndInteriorRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers, cfg.Capacity = 1, 3
		q := newQueueForTest(t, cfg)
		var retryOrder []int
		jobs := make([]*Job, 0, cfg.Capacity)
		for i := range cfg.Capacity {
			attempts := 0
			jobs = append(jobs, tryQueueJob(t, q, Task{RetrySafe: true, Run: func(context.Context) error {
				attempts++
				if attempts == 1 {
					return Retryable(errors.New("synthetic replay"))
				}
				retryOrder = append(retryOrder, i)
				return nil
			}}))
		}
		synctest.Wait()
		if got := q.Stats(); got.Retrying != 3 || got.Active != 0 {
			t.Fatalf("want three delayed jobs: %+v", got)
		}
		if !jobs[1].Cancel() {
			t.Fatal("cancellation of an interior delayed job failed")
		}
		waitQueueJob(t, jobs[0], Succeeded)
		waitQueueJob(t, jobs[1], Cancelled)
		waitQueueJob(t, jobs[2], Succeeded)
		if !slices.Equal(retryOrder, []int{0, 2}) {
			t.Fatalf("same-deadline retry order = %v", retryOrder)
		}
	})
}

func TestExecutionTimeExcludesBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		q := newQueueForTest(t, cfg)
		attempts := 0
		job := tryQueueJob(t, q, Task{RetrySafe: true, Run: func(context.Context) error {
			attempts++
			if attempts == 1 {
				time.Sleep(3 * time.Millisecond)
				return Retryable(errors.New("synthetic replay"))
			}
			time.Sleep(5 * time.Millisecond)
			return nil
		}})
		s := waitQueueJob(t, job, Succeeded)
		if s.ExecutionTime != 8*time.Millisecond || s.FinishedAt.Sub(s.StartedAt) != 8*time.Millisecond+cfg.Retry.InitialDelay {
			t.Fatalf("execution and turnaround time were not separated: %+v", s)
		}
	})
}

func TestRetryClassificationAndExhaustion(t *testing.T) {
	cause := errors.New("task failure")
	tests := []struct {
		name         string
		options      Task
		wantAttempts int
	}{
		{"marked without replay consent", Task{Run: func(context.Context) error { return Retryable(cause) }}, 1},
		{"safe unmarked failure", Task{RetrySafe: true, Run: func(context.Context) error { return cause }}, 1},
		{"marked and safe exhausts", Task{RetrySafe: true, Run: func(context.Context) error { return Retryable(cause) }}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newQueueForTest(t, DefaultConfig())
				job := tryQueueJob(t, q, tt.options)
				s := waitQueueJob(t, job, Failed)
				if s.Attempts != tt.wantAttempts || !errors.Is(s.Err, cause) || job.Cancel() {
					t.Fatalf("failure snapshot = %+v, want %d attempts", s, tt.wantAttempts)
				}
				if stats := q.Stats(); stats.Failed != 1 || stats.Retries != uint64(tt.wantAttempts-1) {
					t.Fatalf("retry outcomes = %+v", stats)
				}
			})
		})
	}
	if Retryable(nil) != nil {
		t.Fatal("Retryable(nil) must return nil")
	}
}

func TestCancelDuringRetryWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Capacity = 1
		q := newQueueForTest(t, cfg)
		job := tryQueueJob(t, q, alwaysRetryQueueTask())
		synctest.Wait()
		if got := job.Snapshot(); got.State != RetryWait || got.Attempts != 1 {
			t.Fatalf("retrying job = %+v", got)
		}
		if _, err := q.TrySubmit(Task{Run: noQueueWork}); !errors.Is(err, ErrFull) {
			t.Fatalf("a delayed retry must use its slot, got %v", err)
		}
		if !job.Cancel() || job.Cancel() {
			t.Fatal("retry cancellation must be idempotent")
		}
		next := tryQueueJob(t, q, Task{Run: noQueueWork})
		waitQueueJob(t, next, Succeeded)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := q.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if got := waitQueueJob(t, job, Cancelled); got.Attempts != 1 || !errors.Is(got.Err, context.Canceled) {
			t.Fatalf("cancelled retry = %+v", got)
		}
		stats := q.Stats()
		if stats.Retrying != 0 || stats.Retries != 1 || stats.Outstanding != 0 {
			t.Fatalf("retry removal = %+v", stats)
		}
	})
}

func TestWorkerSurvivesPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers = 1
		q := newQueueForTest(t, cfg)
		panicked := tryQueueJob(t, q, Task{RetrySafe: true, Run: func(context.Context) error {
			panic("synthetic panic value")
		}})
		later := tryQueueJob(t, q, Task{Run: noQueueWork})
		if s := waitQueueJob(t, panicked, Failed); s.Attempts != 1 || s.Err != ErrTaskPanic {
			t.Fatalf("panic result = %+v", s)
		}
		waitQueueJob(t, later, Succeeded)
		if got := q.Stats(); got.PeakActive != 1 || got.Failed != 1 || got.Succeeded != 1 || got.Retries != 0 {
			t.Fatalf("worker after panic = %+v", got)
		}
	})
}

func TestAttemptChecksCancellationBeforeCallingTask(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	err, retry := invoke(ctx, Task{Run: func(context.Context) error {
		called = true
		return nil
	}})
	if called || retry || !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled attempt called task=%t, retry=%t, error=%v", called, retry, err)
	}
}

func TestGracefulDrainAdmitsNoNewWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers, cfg.Capacity = 1, 3
		q := newQueueForTest(t, cfg)
		delayed := tryQueueJob(t, q, alwaysRetryQueueTask())
		synctest.Wait()
		if delayed.Snapshot().State != RetryWait {
			t.Fatal("expected a pending retry")
		}
		release := make(chan struct{})
		active := tryQueueJob(t, q, Task{Run: func(ctx context.Context) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}})
		queued := tryQueueJob(t, q, Task{Run: noQueueWork})
		waiter := submitQueueJob(q, t.Context(), Task{Run: noQueueWork})
		synctest.Wait()
		expectQueueSubmitBlocked(t, waiter)
		finished := make(chan error, 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		go func() { finished <- q.Shutdown(ctx) }()
		synctest.Wait()
		if result := <-waiter; result.job != nil || !errors.Is(result.err, ErrClosed) {
			t.Fatalf("shutdown must release blocked producers: %+v", result)
		}
		if _, err := q.TrySubmit(Task{Run: noQueueWork}); !errors.Is(err, ErrClosed) {
			t.Fatalf("TrySubmit during drain = %v", err)
		}
		select {
		case err := <-finished:
			t.Fatalf("shutdown returned while a job was still active: %v", err)
		default:
		}
		close(release)
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		waitQueueJob(t, active, Succeeded)
		waitQueueJob(t, queued, Succeeded)
		if s := waitQueueJob(t, delayed, Failed); s.Attempts != cfg.Retry.MaxAttempts {
			t.Fatalf("graceful drain abandoned retries: %+v", s)
		}
		if err := q.Shutdown(ctx); err != nil {
			t.Fatalf("repeated Shutdown = %v", err)
		}
		if _, err := q.Submit(ctx, Task{Run: noQueueWork}); !errors.Is(err, ErrClosed) {
			t.Fatalf("Submit after drain = %v", err)
		}
	})
}

func TestAbortEscalatesTimedOutDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Workers, cfg.Capacity = 1, 3
		q := newQueueForTest(t, cfg)
		delayed := tryQueueJob(t, q, alwaysRetryQueueTask())
		synctest.Wait()
		active := tryQueueJob(t, q, Task{Run: waitForQueueCancellation})
		queued := tryQueueJob(t, q, Task{Run: noQueueWork})
		synctest.Wait()
		if stats := q.Stats(); stats.Ready != 1 || stats.Active != 1 || stats.Retrying != 1 {
			t.Fatalf("fixture did not reach mixed states: %+v", stats)
		}
		drain, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := q.Shutdown(drain); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed out drain = %v", err)
		}
		if s := active.Snapshot(); s.State != Running || s.CancelRequested {
			t.Fatalf("ending shutdown wait must leave drain running: %+v", s)
		}
		abort, cancelAbort := context.WithTimeout(t.Context(), time.Second)
		defer cancelAbort()
		if err := q.Abort(abort); err != nil {
			t.Fatal(err)
		}
		if err := q.Abort(abort); err != nil {
			t.Fatalf("repeated Abort = %v", err)
		}
		for _, job := range []*Job{active, queued, delayed} {
			s := waitQueueJob(t, job, Cancelled)
			if !errors.Is(s.Err, context.Canceled) || !s.CancelRequested {
				t.Fatalf("abort snapshot = %+v", s)
			}
		}
		if stats := q.Stats(); stats.Cancelled != 3 || stats.Outstanding != 0 || stats.Active != 0 ||
			stats.Ready != 0 || stats.Retrying != 0 {
			t.Fatalf("after abort = %+v", stats)
		}
	})
}

func TestIDAndCounterSaturation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Capacity = 1
		q := newQueueForTest(t, cfg)
		q.mu.Lock()
		q.stats.Rejected = math.MaxUint64
		q.stats.BackpressureWaits = math.MaxUint64
		q.nextID = math.MaxUint64 - 2
		q.mu.Unlock()
		first := tryQueueJob(t, q, Task{Run: waitForQueueCancellation})
		if _, err := q.TrySubmit(Task{Run: noQueueWork}); !errors.Is(err, ErrFull) {
			t.Fatalf("expected full queue: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		submitted := submitQueueJob(q, ctx, Task{Run: noQueueWork})
		synctest.Wait()
		expectQueueSubmitBlocked(t, submitted)
		cancel()
		if result := <-submitted; !errors.Is(result.err, context.Canceled) {
			t.Fatalf("cancelled waiter = %v", result.err)
		}
		first.Cancel()
		waitQueueJob(t, first, Cancelled)
		last := tryQueueJob(t, q, Task{Run: noQueueWork})
		if s := waitQueueJob(t, last, Succeeded); s.ID != math.MaxUint64 {
			t.Fatalf("last possible job ID = %d", s.ID)
		}
		if _, err := q.TrySubmit(Task{Run: noQueueWork}); !errors.Is(err, ErrIDExhausted) {
			t.Fatalf("ID exhaustion on TrySubmit = %v", err)
		}
		if _, err := q.Submit(t.Context(), Task{Run: noQueueWork}); !errors.Is(err, ErrIDExhausted) {
			t.Fatalf("ID exhaustion on Submit = %v", err)
		}
		if stats := q.Stats(); stats.Rejected != math.MaxUint64 || stats.BackpressureWaits != math.MaxUint64 {
			t.Fatalf("saturating counters rolled over: %+v", stats)
		}
	})
}

type queueSubmission struct {
	job *Job
	err error
}

func submitQueueJob(q *Queue, ctx context.Context, task Task) <-chan queueSubmission {
	result := make(chan queueSubmission, 1)
	go func() {
		job, err := q.Submit(ctx, task)
		result <- queueSubmission{job: job, err: err}
	}()
	return result
}

func expectQueueSubmitBlocked(t *testing.T, result <-chan queueSubmission) {
	t.Helper()
	select {
	case completed := <-result:
		t.Fatalf("submission completed while capacity was exhausted: %+v", completed)
	default:
	}
}

func newQueueForTest(t *testing.T, cfg Config) *Queue {
	t.Helper()
	q, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := q.Abort(ctx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	return q
}

func tryQueueJob(t *testing.T, q *Queue, task Task) *Job {
	t.Helper()
	job, err := q.TrySubmit(task)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func waitQueueJob(t *testing.T, job *Job, state State) Snapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := job.Wait(ctx)
	if err != nil || s.State != state || !s.State.Terminal() || s.FinishedAt.IsZero() {
		t.Fatalf("want terminal %s, got %+v and %v", state, s, err)
	}
	return s
}

func noQueueWork(context.Context) error { return nil }

func waitForQueueCancellation(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func alwaysRetryQueueTask() Task {
	return Task{RetrySafe: true, Run: func(context.Context) error {
		return Retryable(errors.New("synthetic retryable failure"))
	}}
}
