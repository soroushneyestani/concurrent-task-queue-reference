package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/soroushneyestani/concurrent-task-queue-reference/queue"
)

func TestCommandUsage(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		code int
		text string
	}{
		{name: "help", args: []string{"--help"}, text: "Usage: concurrent-task-queue"},
		{name: "version", args: []string{"--version"}, text: "concurrent-task-queue 0.1.0"},
		{name: "demo help", args: []string{"demo", "--help"}, text: "Usage: concurrent-task-queue demo"},
		{name: "bench help", args: []string{"bench", "--help"}, text: "worker pool size"},
		{name: "unknown command", args: []string{"unknown"}, code: 2, text: "Invalid command"},
		{name: "extra demo argument", args: []string{"demo", "extra"}, code: 2, text: "Invalid command"},
		{name: "extra benchmark argument", args: []string{"bench", "extra"}, code: 2, text: "Unexpected positional arguments"},
		{name: "invalid jobs", args: []string{"bench", "--jobs", "100001"}, code: 2, text: "--jobs must be between"},
		{name: "invalid workers", args: []string{"bench", "--workers", "0"}, code: 2, text: "--workers must be between"},
		{name: "invalid capacity", args: []string{"bench", "--capacity", "65537"}, code: 2, text: "--capacity must be between"},
		{name: "invalid producers", args: []string{"bench", "--producers", "65"}, code: 2, text: "--producers must be between"},
		{name: "invalid admission", args: []string{"bench", "--admission", "drop"}, code: 2, text: "unsupported admission policy"},
		{name: "invalid workload", args: []string{"bench", "--workload", "remote"}, code: 2, text: "unsupported workload"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(t.Context(), test.args, &out, &errOut); code != test.code {
				t.Fatalf("exit = %d, want %d; stdout=%q stderr=%q", code, test.code, &out, &errOut)
			}
			if !strings.Contains(out.String()+errOut.String(), test.text) {
				t.Errorf("missing %q; stdout=%q stderr=%q", test.text, &out, &errOut)
			}
		})
	}
}

func TestDemoJobLifecycle(t *testing.T) {
	var report demoReport
	decodeReport(t, []string{"demo"}, &report)
	if report.Workers != 1 || report.Capacity != 3 || !report.FullQueueRejected || !report.SubmissionClosed ||
		report.Accepted != 3 || report.Cancelled != 2 || report.Succeeded != 1 || report.RetryCount != 1 || len(report.Jobs) != 3 {
		t.Fatalf("unexpected demo report: %+v", report)
	}
	if report.Jobs[0].State != queue.Cancelled || report.Jobs[0].Attempts != 1 ||
		report.Jobs[1].State != queue.Cancelled || report.Jobs[1].Attempts != 0 ||
		report.Jobs[2].State != queue.Succeeded || report.Jobs[2].Attempts != 2 {
		t.Errorf("unexpected demo job outcomes: %+v", report.Jobs)
	}
}

func TestMixedBenchmarkReportsObservedWork(t *testing.T) {
	var report benchmarkReport
	decodeReport(t, []string{"bench", "--workload", "mixed", "--jobs", "32", "--workers", "2", "--capacity", "4", "--producers", "2"}, &report)
	if report.Workload != "mixed" || report.Admission != "wait" || report.Jobs != 32 || report.Workers != 2 || report.Capacity != 4 || report.Producers != 2 || report.WarmupJobs != 0 {
		t.Errorf("unexpected benchmark options: %+v", report)
	}
	if report.Accepted != 32 || report.Rejected != 0 || report.Failed != 4 || report.Succeeded != 28 || report.RetryCount != 7 || report.Cancelled != 0 {
		t.Errorf("unexpected mixed outcomes: %+v", report)
	}
	if report.PeakOutstanding < 1 || report.PeakOutstanding > 4 || report.PeakReady > 4 || report.PeakActive < 1 || report.PeakActive > 2 {
		t.Errorf("unexpected concurrency bounds: %+v", report)
	}
	if report.ElapsedNS < report.SubmissionElapsedNS || report.SubmissionElapsedNS <= 0 || report.CompletionPerSecond <= 0 || report.SubmissionPerSecond <= 0 {
		t.Errorf("invalid benchmark intervals: %+v", report)
	}
	for _, p := range []latencyPercentiles{report.SubmitLatencyNS, report.QueueWaitNS, report.ExecutionNS, report.EndToEndNS} {
		if p.P50 < 0 || p.P95 < p.P50 || p.P99 < p.P95 {
			t.Errorf("invalid latency percentiles: %+v", p)
		}
	}
}

func TestBenchmarkRejectAccounting(t *testing.T) {
	var report benchmarkReport
	decodeReport(t, []string{"bench", "--workload", "io", "--jobs", "32", "--workers", "1", "--capacity", "1", "--producers", "1", "--admission", "reject"}, &report)
	if report.Admission != "reject" || report.Accepted == 0 || report.PeakOutstanding != 1 ||
		report.Accepted+report.Rejected != 32 || report.Accepted != report.Succeeded || report.BackpressureWaits != 0 {
		t.Errorf("unexpected rejection-mode accounting: %+v", report)
	}
}

func TestBenchmarkCancellationExit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out, errOut bytes.Buffer
	if code := run(ctx, []string{"bench"}, &out, &errOut); code != 1 || out.Len() != 0 || !strings.Contains(errOut.String(), context.Canceled.Error()) {
		t.Fatalf("unexpected cancellation: code=%d stdout=%q stderr=%q", code, &out, &errOut)
	}
}

func TestLatencyPercentiles(t *testing.T) {
	if got := percentiles(nil); got != (latencyPercentiles{}) {
		t.Errorf("empty percentiles = %+v", got)
	}
	samples := make([]time.Duration, 100)
	for i := range samples {
		samples[i] = time.Duration(len(samples) - i)
	}
	if got := percentiles(samples); got != (latencyPercentiles{P50: 50, P95: 95, P99: 99}) {
		t.Errorf("nearest rank percentiles = %+v", got)
	}
}

func decodeReport(t *testing.T, args []string, result any) {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run(t.Context(), args, &out, &errOut); code != 0 || errOut.Len() != 0 {
		t.Fatalf("command %v failed: code=%d stdout=%q stderr=%q", args, code, &out, &errOut)
	}
	if err := json.Unmarshal(out.Bytes(), result); err != nil {
		t.Fatalf("decode report: %v", err)
	}
}
