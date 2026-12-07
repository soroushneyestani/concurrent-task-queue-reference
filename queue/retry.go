package queue

import (
	"container/heap"
	"time"
)

// RetryPolicy counts the first attempt against MaxAttempts. Backoff doubles
// after each failed attempt up to MaxDelay.
type RetryPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

func (p RetryPolicy) delayAfter(attempt int) time.Duration {
	delay := p.InitialDelay
	for n := 1; n < attempt; n++ {
		if delay > p.MaxDelay/2 {
			return p.MaxDelay
		}
		delay *= 2
	}
	return delay
}

type retryableError struct{ cause error }

func (e retryableError) Error() string { return e.cause.Error() }
func (e retryableError) Unwrap() error { return e.cause }

// Retryable marks an error as eligible for another attempt when the task is
// explicitly retry-safe. It returns nil for a nil argument.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return retryableError{cause: err}
}

type retryHeap []*Job

func (h retryHeap) Len() int { return len(h) }

func (h retryHeap) Less(i, j int) bool {
	if h[i].retryAt.Equal(h[j].retryAt) {
		return h[i].snapshot.ID < h[j].snapshot.ID
	}
	return h[i].retryAt.Before(h[j].retryAt)
}

func (h retryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].retryIndex, h[j].retryIndex = i, j
}

func (h *retryHeap) Push(value any) {
	job := value.(*Job)
	job.retryIndex = len(*h)
	*h = append(*h, job)
}

func (h *retryHeap) Pop() any {
	last := len(*h) - 1
	job := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	job.retryIndex = -1
	return job
}

func (q *Queue) wakeRetry() {
	select {
	case q.retryWake <- struct{}{}:
	default:
	}
}

func (q *Queue) scheduleRetries() {
	var timer *time.Timer
	for {
		q.mu.Lock()
		if q.stoppedLocked() {
			q.mu.Unlock()
			if timer != nil {
				timer.Stop()
			}
			q.workers.Wait()
			close(q.done)
			return
		}
		for len(q.retrying) > 0 && !q.retrying[0].retryAt.After(time.Now()) {
			q.enqueueLocked(heap.Pop(&q.retrying).(*Job))
		}
		var timerReady <-chan time.Time
		if len(q.retrying) > 0 {
			delay := time.Until(q.retrying[0].retryAt)
			if timer == nil {
				timer = time.NewTimer(delay)
			} else {
				timer.Reset(delay)
			}
			timerReady = timer.C
		}
		q.mu.Unlock()
		select {
		case <-q.retryWake:
			if timerReady != nil {
				timer.Stop()
			}
		case <-timerReady:
		}
	}
}
