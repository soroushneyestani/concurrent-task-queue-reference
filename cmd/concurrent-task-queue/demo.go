package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/soroushneyestani/concurrent-task-queue-reference/queue"
)

var errTransient = errors.New("synthetic transient failure")

type demoJobResult struct {
	Name     string      `json:"name"`
	State    queue.State `json:"state"`
	Attempts int         `json:"attempts"`
}

type demoReport struct {
	Workers           int             `json:"workers"`
	Capacity          int             `json:"capacity"`
	FullQueueRejected bool            `json:"full_queue_rejected"`
	SubmissionClosed  bool            `json:"submission_closed"`
	Accepted          uint64          `json:"accepted"`
	Cancelled         uint64          `json:"cancelled"`
	Succeeded         uint64          `json:"succeeded"`
	RetryCount        uint64          `json:"retry_count"`
	Jobs              []demoJobResult `json:"jobs"`
}

func demo(parent context.Context) (demoReport, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return demoReport{}, err
	}
	cfg := queue.DefaultConfig()
	cfg.Workers = 1
	cfg.Capacity = 3
	cfg.Retry = queue.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}
	q, err := queue.New(cfg)
	if err != nil {
		return demoReport{}, err
	}
	defer abortQueue(q)

	runningStarted := make(chan struct{})
	running, err := q.TrySubmit(queue.Task{Run: func(ctx context.Context) error {
		close(runningStarted)
		<-ctx.Done()
		return ctx.Err()
	}})
	if err != nil {
		return demoReport{}, err
	}
	select {
	case <-runningStarted:
	case <-ctx.Done():
		return demoReport{}, fmt.Errorf("wait for running job: %w", ctx.Err())
	}
	queued, err := q.TrySubmit(queue.Task{Run: runNoop})
	if err != nil {
		return demoReport{}, err
	}
	retrying, err := q.TrySubmit(retryOnceTask())
	if err != nil {
		return demoReport{}, err
	}
	if _, err = q.TrySubmit(queue.Task{Run: runNoop}); !errors.Is(err, queue.ErrFull) {
		return demoReport{}, fmt.Errorf("expected full queue rejection, received %v", err)
	}
	if !queued.Cancel() || !running.Cancel() {
		return demoReport{}, errors.New("expected both cancellation requests to change job state")
	}
	if err := q.Shutdown(ctx); err != nil {
		return demoReport{}, fmt.Errorf("drain queue: %w", err)
	}
	if _, err = q.TrySubmit(queue.Task{Run: runNoop}); !errors.Is(err, queue.ErrClosed) {
		return demoReport{}, fmt.Errorf("expected closed queue rejection, received %v", err)
	}
	stats := q.Stats()
	jobs := []demoJobResult{
		jobResult("running cancellation", running),
		jobResult("queued cancellation", queued),
		jobResult("retry and success", retrying),
	}
	if jobs[0].State != queue.Cancelled || jobs[0].Attempts != 1 ||
		jobs[1].State != queue.Cancelled || jobs[1].Attempts != 0 ||
		jobs[2].State != queue.Succeeded || jobs[2].Attempts != 2 {
		return demoReport{}, errors.New("job states did not match the demonstration")
	}
	return demoReport{
		Workers: cfg.Workers, Capacity: cfg.Capacity, FullQueueRejected: true, SubmissionClosed: true,
		Accepted: stats.Accepted, Cancelled: stats.Cancelled, Succeeded: stats.Succeeded,
		RetryCount: stats.Retries, Jobs: jobs,
	}, nil
}

func jobResult(name string, job *queue.Job) demoJobResult {
	s := job.Snapshot()
	return demoJobResult{Name: name, State: s.State, Attempts: s.Attempts}
}

func retryOnceTask() queue.Task {
	first := true
	return queue.Task{RetrySafe: true, Run: func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if first {
			first = false
			return queue.Retryable(errTransient)
		}
		return nil
	}}
}
