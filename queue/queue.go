// Package queue provides a bounded, in-process worker pool.
package queue

import (
	"container/heap"
	"container/list"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

var (
	ErrFull          = errors.New("queue capacity is exhausted")
	ErrClosed        = errors.New("queue is no longer accepting jobs")
	ErrInvalidConfig = errors.New("invalid queue configuration")
	ErrInvalidTask   = errors.New("task requires a handler")
	ErrIDExhausted   = errors.New("queue job IDs are exhausted")
	ErrTaskPanic     = errors.New("task panicked")
)

// Config defines the worker limit, nonterminal job capacity, and retry policy.
type Config struct {
	Workers  int
	Capacity int
	Retry    RetryPolicy
}

// DefaultConfig returns a four-worker queue with 64 job slots.
func DefaultConfig() Config {
	return Config{
		Workers:  4,
		Capacity: 64,
		Retry: RetryPolicy{
			MaxAttempts:  3,
			InitialDelay: 10 * time.Millisecond,
			MaxDelay:     100 * time.Millisecond,
		},
	}
}

func (c Config) validate() error {
	switch {
	case c.Workers < 1 || c.Workers > 64:
		return fmt.Errorf("%w: workers must be between 1 and 64", ErrInvalidConfig)
	case c.Capacity < 1 || c.Capacity > 65_536:
		return fmt.Errorf("%w: capacity must be between 1 and 65536", ErrInvalidConfig)
	case c.Retry.MaxAttempts < 1 || c.Retry.MaxAttempts > 16:
		return fmt.Errorf("%w: attempts must be between 1 and 16", ErrInvalidConfig)
	case c.Retry.InitialDelay <= 0 || c.Retry.InitialDelay > c.Retry.MaxDelay || c.Retry.MaxDelay > time.Minute:
		return fmt.Errorf("%w: retry delays must satisfy 0 < initial <= maximum <= 1m", ErrInvalidConfig)
	default:
		return nil
	}
}

// Task is a cooperative handler. It must return or unwind through an ordinary
// panic. Set RetrySafe only when replaying the handler's side effects is safe.
type Task struct {
	Run       func(context.Context) error
	RetrySafe bool
}

// State describes a job's lifecycle.
type State string

const (
	Queued    State = "queued"
	Running   State = "running"
	RetryWait State = "retry_wait"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Cancelled State = "cancelled"
)

// Terminal reports whether the state is final.
func (s State) Terminal() bool {
	return s == Succeeded || s == Failed || s == Cancelled
}

// Snapshot is the job state and timestamps at a single observation.
// ExecutionTime includes completed attempts. Err contains the terminal error.
type Snapshot struct {
	ID              uint64
	State           State
	Attempts        int
	Err             error
	EnqueuedAt      time.Time
	StartedAt       time.Time
	FinishedAt      time.Time
	ExecutionTime   time.Duration
	CancelRequested bool
}

// Stats is one consistent view of queue counts. Retries counts scheduled
// retries, including retries cancelled before another attempt. Rejected
// counts immediate capacity rejections. BackpressureWaits counts submissions
// that encountered a full queue once per Submit call.
type Stats struct {
	Ready, Active, Retrying, Outstanding             int
	PeakReady, PeakActive, PeakOutstanding           int
	Accepted, Rejected, Succeeded, Failed, Cancelled uint64
	Retries, BackpressureWaits                       uint64
}

// Job is a handle returned for an accepted task. A caller may retain it for
// status inspection after the queue releases the task's slot.
type Job struct {
	queue      *Queue
	done       chan struct{}
	snapshot   Snapshot
	task       Task
	cancel     context.CancelFunc
	ready      *list.Element
	retryAt    time.Time
	retryIndex int
}

// Snapshot returns the current job state. Handler errors should be immutable
// once returned by the handler.
func (j *Job) Snapshot() Snapshot {
	j.queue.mu.Lock()
	defer j.queue.mu.Unlock()
	return j.snapshot
}

// Wait waits for a terminal snapshot or for ctx to end. A job failure is
// reported in the snapshot. Ending the wait never cancels the job.
func (j *Job) Wait(ctx context.Context) (Snapshot, error) {
	if err := wait(ctx, j.done); err != nil {
		return Snapshot{}, err
	}
	return j.Snapshot(), nil
}

// Cancel reports whether this call accepted the first cancellation request.
// Queued and delayed jobs become terminal immediately. Running jobs retain
// their slots until their handlers return.
func (j *Job) Cancel() bool {
	q := j.queue
	q.mu.Lock()
	accepted, cancel := q.cancelLocked(j)
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return accepted
}

type phase uint8

const (
	accepting phase = iota
	draining
	aborting
)

// Queue runs accepted jobs on a fixed pool of workers. Use New to construct
// a Queue. The queue retains only nonterminal jobs.
type Queue struct {
	mu       sync.Mutex
	config   Config
	phase    phase
	nextID   uint64
	ready    list.List
	retrying retryHeap
	live     map[*Job]struct{}
	stats    Stats

	hasWork   *sync.Cond
	hasSpace  chan struct{}
	retryWake chan struct{}
	workers   sync.WaitGroup
	done      chan struct{}
}

// New validates config and starts the workers. Call Shutdown or Abort when
// the queue will receive no more tasks.
func New(config Config) (*Queue, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	q := &Queue{
		config:    config,
		live:      make(map[*Job]struct{}),
		retryWake: make(chan struct{}, 1),
		done:      make(chan struct{}),
	}
	q.hasWork = sync.NewCond(&q.mu)
	for range config.Workers {
		q.workers.Go(q.work)
	}
	go q.scheduleRetries()
	return q, nil
}

// Submit waits for a capacity slot until ctx ends or the queue stops
// accepting work. The submission context controls admission only.
func (q *Queue) Submit(ctx context.Context, task Task) (*Job, error) {
	if task.Run == nil {
		return nil, ErrInvalidTask
	}
	done := ctx.Done()
	waited := false
	for {
		q.mu.Lock()
		select {
		case <-done:
			q.mu.Unlock()
			return nil, ctx.Err()
		default:
		}
		if q.phase != accepting || len(q.live) < q.config.Capacity || q.nextID == math.MaxUint64 {
			job, err := q.admitLocked(task)
			q.mu.Unlock()
			return job, err
		}
		if !waited {
			increment(&q.stats.BackpressureWaits)
			waited = true
		}
		if q.hasSpace == nil {
			q.hasSpace = make(chan struct{})
		}
		available := q.hasSpace
		q.mu.Unlock()
		select {
		case <-done:
			return nil, ctx.Err()
		case <-available:
		}
	}
}

// TrySubmit attempts admission without waiting for capacity.
func (q *Queue) TrySubmit(task Task) (*Job, error) {
	if task.Run == nil {
		return nil, ErrInvalidTask
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.admitLocked(task)
}

func (q *Queue) admitLocked(task Task) (*Job, error) {
	switch {
	case q.phase != accepting:
		return nil, ErrClosed
	case q.nextID == math.MaxUint64:
		return nil, ErrIDExhausted
	case len(q.live) == q.config.Capacity:
		increment(&q.stats.Rejected)
		return nil, ErrFull
	}
	q.nextID++
	job := &Job{
		queue:      q,
		done:       make(chan struct{}),
		task:       task,
		retryIndex: -1,
		snapshot: Snapshot{
			ID:         q.nextID,
			EnqueuedAt: time.Now(),
		},
	}
	q.live[job] = struct{}{}
	q.stats.Accepted++
	q.stats.PeakOutstanding = max(q.stats.PeakOutstanding, len(q.live))
	q.enqueueLocked(job)
	return job, nil
}

func (q *Queue) enqueueLocked(job *Job) {
	job.snapshot.State = Queued
	job.ready = q.ready.PushBack(job)
	q.stats.PeakReady = max(q.stats.PeakReady, q.ready.Len())
	q.hasWork.Signal()
}

// Stats returns the queue's counters and current occupancy.
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := q.stats
	stats.Ready = q.ready.Len()
	stats.Retrying = len(q.retrying)
	stats.Outstanding = len(q.live)
	return stats
}

// Shutdown stops admission and drains all accepted work, including delayed
// retries. Ending ctx stops only the caller's wait.
func (q *Queue) Shutdown(ctx context.Context) error {
	q.mu.Lock()
	if q.phase == accepting {
		q.phase = draining
		q.notifyStopLocked()
	}
	q.mu.Unlock()
	return wait(ctx, q.done)
}

// Abort stops admission, cancels ready and delayed jobs, and signals running
// handlers. It may escalate a drain. Ending ctx stops only the caller's wait.
func (q *Queue) Abort(ctx context.Context) error {
	q.mu.Lock()
	var cancels []context.CancelFunc
	if q.phase != aborting {
		q.phase = aborting
		for job := range q.live {
			if _, cancel := q.cancelLocked(job); cancel != nil {
				cancels = append(cancels, cancel)
			}
		}
		q.notifyStopLocked()
	}
	q.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return wait(ctx, q.done)
}

func (q *Queue) notifyStopLocked() {
	q.notifySpaceLocked()
	q.hasWork.Broadcast()
	q.wakeRetry()
}

func (q *Queue) notifySpaceLocked() {
	if q.hasSpace != nil {
		close(q.hasSpace)
		q.hasSpace = nil
	}
}

func (q *Queue) cancelLocked(job *Job) (bool, context.CancelFunc) {
	snapshot := &job.snapshot
	if snapshot.State.Terminal() || snapshot.CancelRequested {
		return false, nil
	}
	snapshot.CancelRequested = true
	switch snapshot.State {
	case Running:
		return true, job.cancel
	case Queued:
		q.ready.Remove(job.ready)
		job.ready = nil
	case RetryWait:
		heap.Remove(&q.retrying, job.retryIndex)
		q.wakeRetry()
	}
	q.finishLocked(job, Cancelled, context.Canceled)
	return true, nil
}

func (q *Queue) work() {
	for {
		job, ctx, cancel := q.beginAttempt()
		if job == nil {
			return
		}
		start := time.Now()
		err, retry := invoke(ctx, job.task)
		elapsed := time.Since(start)
		cancel()
		q.endAttempt(job, elapsed, err, retry)
	}
}

func (q *Queue) beginAttempt() (*Job, context.Context, context.CancelFunc) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.ready.Len() == 0 {
		if q.stoppedLocked() {
			return nil, nil, nil
		}
		q.hasWork.Wait()
	}
	job := q.ready.Remove(q.ready.Front()).(*Job)
	job.ready = nil
	snapshot := &job.snapshot
	snapshot.State = Running
	snapshot.Attempts++
	if snapshot.Attempts == 1 {
		snapshot.StartedAt = time.Now()
	}
	q.stats.Active++
	q.stats.PeakActive = max(q.stats.PeakActive, q.stats.Active)
	ctx, cancel := context.WithCancel(context.Background())
	job.cancel = cancel
	return job, ctx, cancel
}

func invoke(ctx context.Context, task Task) (err error, retry bool) {
	if err = ctx.Err(); err != nil {
		return err, false
	}
	returned := false
	defer func() {
		if !returned {
			recover()
			err, retry = ErrTaskPanic, false
		}
	}()
	err = task.Run(ctx)
	var marked retryableError
	retry = task.RetrySafe && errors.As(err, &marked)
	returned = true
	return err, retry
}

func (q *Queue) endAttempt(job *Job, elapsed time.Duration, err error, retry bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stats.Active--
	job.cancel = nil
	snapshot := &job.snapshot
	snapshot.ExecutionTime += min(elapsed, time.Duration(math.MaxInt64)-snapshot.ExecutionTime)
	switch {
	case snapshot.CancelRequested:
		q.finishLocked(job, Cancelled, context.Canceled)
	case err == nil:
		q.finishLocked(job, Succeeded, nil)
	case retry && snapshot.Attempts < q.config.Retry.MaxAttempts:
		snapshot.State = RetryWait
		job.retryAt = time.Now().Add(q.config.Retry.delayAfter(snapshot.Attempts))
		heap.Push(&q.retrying, job)
		increment(&q.stats.Retries)
		q.wakeRetry()
	default:
		q.finishLocked(job, Failed, err)
	}
}

func (q *Queue) finishLocked(job *Job, state State, err error) {
	job.snapshot.State = state
	job.snapshot.Err = err
	job.snapshot.FinishedAt = time.Now()
	job.task = Task{}
	delete(q.live, job)
	switch state {
	case Succeeded:
		q.stats.Succeeded++
	case Failed:
		q.stats.Failed++
	case Cancelled:
		q.stats.Cancelled++
	}
	close(job.done)
	q.notifySpaceLocked()
	if q.stoppedLocked() {
		q.hasWork.Broadcast()
		q.wakeRetry()
	}
}

func (q *Queue) stoppedLocked() bool {
	return q.phase != accepting && len(q.live) == 0
}

func increment(counter *uint64) {
	if *counter < math.MaxUint64 {
		(*counter)++
	}
}

func wait(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// Prefer a finished operation if its result is already available.
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
