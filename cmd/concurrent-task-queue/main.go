// Command concurrent-task-queue runs local queue demonstrations and benchmarks.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/soroushneyestani/concurrent-task-queue-reference/queue"
)

const version = "0.1.0"

const usage = `Usage: concurrent-task-queue <command>

  demo          Demonstrate a full queue, cancellation, retry, and shutdown
  bench         Measure a bounded synthetic workload as JSON
  --version     Print the command version
  --help        Show this help

Run concurrent-task-queue bench --help for workload and concurrency options.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, out, errOut io.Writer) int {
	if len(args) == 0 || (len(args) == 1 && (args[0] == "--help" || args[0] == "-h")) {
		fmt.Fprint(out, usage)
		return 0
	}
	switch args[0] {
	case "--version":
		if len(args) == 1 {
			fmt.Fprintln(out, "concurrent-task-queue", version)
			return 0
		}
	case "demo":
		if len(args) == 1 {
			report, err := demo(ctx)
			return writeReport(report, err, out, errOut)
		}
		if len(args) == 2 && (args[1] == "--help" || args[1] == "-h") {
			fmt.Fprintln(out, "Usage: concurrent-task-queue demo")
			return 0
		}
	case "bench":
		return runBenchmark(ctx, args[1:], out, errOut)
	}
	fmt.Fprintln(errOut, "Invalid command or arguments. Run concurrent-task-queue --help.")
	return 2
}

func writeReport(report any, err error, out, errOut io.Writer) int {
	if err == nil {
		err = json.NewEncoder(out).Encode(report)
	}
	if err != nil {
		fmt.Fprintln(errOut, err)
		return 1
	}
	return 0
}

// limit cleanup time if the command's context has already expired
func abortQueue(q *queue.Queue) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = q.Abort(ctx)
}
