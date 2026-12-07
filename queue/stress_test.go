package queue_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/soroushneyestani/concurrent-task-queue-reference/queue"
)

func TestStressConcurrentAdmissions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const producers, jobsPerProducer = 8, 128
		cfg := queue.DefaultConfig()
		cfg.Workers, cfg.Capacity = 4, 24
		q, err := queue.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		defer abortForTest(t, q)

		barrier := make(chan struct{})
		prime := make([]*queue.Job, 0, cfg.Capacity)
		for i := 0; i < cfg.Capacity; i++ {
			job, err := q.TrySubmit(queue.Task{Run: func(ctx context.Context) error {
				select {
				case <-barrier:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			prime = append(prime, job)
		}
		synctest.Wait()
		full := q.Stats()
		if full.Ready != 20 || full.Active != 4 || full.Outstanding != 24 {
			t.Fatalf("saturated queue accounting: %+v", full)
		}
		if _, err := q.TrySubmit(queue.Task{Run: func(context.Context) error { return nil }}); !errors.Is(err, queue.ErrFull) {
			t.Fatalf("full queue returned %v", err)
		}

		accepted := make([][]*queue.Job, producers)
		producerErrors := make([]error, producers)
		var submitted sync.WaitGroup
		failure := errors.New("synthetic permanent failure")
		transient := queue.Retryable(errors.New("synthetic transient failure"))
		for worker := 0; worker < producers; worker++ {
			submitted.Go(func() {
				jobs := make([]*queue.Job, 0, jobsPerProducer)
				for i := 0; i < jobsPerProducer; i++ {
					kind := i % 8
					var attempts atomic.Int32
					job, err := q.Submit(ctx, queue.Task{
						RetrySafe: kind == 0,
						Run: func(ctx context.Context) error {
							switch kind {
							case 0:
								if attempts.Add(1) == 1 {
									return transient
								}
							case 1:
								return failure
							case 2:
								<-ctx.Done()
								return ctx.Err()
							}
							return nil
						},
					})
					if err != nil {
						producerErrors[worker] = err
						return
					}
					if kind == 2 && !job.Cancel() {
						producerErrors[worker] = errors.New("job completed before its required cancellation")
						return
					}
					jobs = append(jobs, job)
				}
				accepted[worker] = jobs
			})
		}
		synctest.Wait()
		if got := q.Stats().BackpressureWaits; got != producers {
			t.Fatalf("blocked submitter count = %d, want %d", got, producers)
		}
		close(barrier)
		submitted.Wait()
		for _, err := range producerErrors {
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := q.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		all := append(accepted, prime)
		ids := make(map[uint64]bool)
		for _, group := range all {
			for _, job := range group {
				state, err := job.Wait(ctx)
				if err != nil || ids[state.ID] || state.ID == 0 {
					t.Fatalf("invalid or duplicate terminal job: %+v, %v", state, err)
				}
				ids[state.ID] = true
			}
		}
		want := uint64(producers*jobsPerProducer + cfg.Capacity)
		stats := q.Stats()
		if len(ids) != int(want) || stats.Accepted != want || stats.Succeeded != want-256 ||
			stats.Failed != 128 || stats.Cancelled != 128 || stats.Retries != 128 ||
			stats.Ready+stats.Active+stats.Retrying+stats.Outstanding != 0 ||
			stats.PeakOutstanding != cfg.Capacity || stats.PeakActive != cfg.Workers || stats.Rejected != 1 {
			t.Fatalf("terminal job reconciliation failed: %d IDs, %+v", len(ids), stats)
		}
	})
}

func TestStressConcurrentShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := queue.DefaultConfig()
		cfg.Workers, cfg.Capacity = 2, 8
		q, err := queue.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		defer abortForTest(t, q)
		block := queue.Task{Run: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}}
		for range cfg.Capacity {
			if _, err := q.TrySubmit(block); err != nil {
				t.Fatal(err)
			}
		}
		submissionResults := make(chan error, 6)
		for range cap(submissionResults) {
			go func() {
				_, err := q.Submit(ctx, block)
				submissionResults <- err
			}()
		}
		synctest.Wait()
		if q.Stats().BackpressureWaits != uint64(cap(submissionResults)) {
			t.Fatal("expected blocked producers before shutdown")
		}
		stopped := make(chan error, 4)
		for range 3 {
			go func() { stopped <- q.Shutdown(ctx) }()
		}
		go func() { stopped <- q.Abort(ctx) }()
		for range cap(submissionResults) {
			if err := <-submissionResults; !errors.Is(err, queue.ErrClosed) {
				t.Errorf("blocked submission returned %v", err)
			}
		}
		for range cap(stopped) {
			if err := <-stopped; err != nil {
				t.Errorf("shutdown returned %v", err)
			}
		}
		if stats := q.Stats(); stats.Cancelled != uint64(cfg.Capacity) || stats.Outstanding != 0 {
			t.Fatalf("shutdown left admitted work behind: %+v", stats)
		}
	})
}

func abortForTest(t *testing.T, q *queue.Queue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := q.Abort(ctx); err != nil {
		t.Error(err)
	}
}
