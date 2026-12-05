package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis/api"
	"sis/task"
)

type config struct {
	addr            string
	workers         int
	queue           int
	taskTimeout     time.Duration
	submitWait      time.Duration
	shutdownTimeout time.Duration
	delay           time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", ":8080", "address to listen on")
	flag.IntVar(&cfg.workers, "workers", 4, "number of worker goroutines (at least 2)")
	flag.IntVar(&cfg.queue, "queue", 16, "task queue capacity")
	flag.DurationVar(&cfg.taskTimeout, "task-timeout", 30*time.Second, "maximum processing time of one task (0 = no limit)")
	flag.DurationVar(&cfg.submitWait, "submit-wait", 0, "how long POST /tasks waits for room in a full queue (0 = answer 503 at once)")
	flag.DurationVar(&cfg.shutdownTimeout, "shutdown-timeout", 15*time.Second, "how long graceful shutdown may take")
	flag.DurationVar(&cfg.delay, "delay", 0, "demo only: extra time every task takes, to watch the queue and shutdown")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(cfg config) error {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	var proc task.Processor = task.NumberProcessor{}
	if cfg.delay > 0 {
		proc = slowProcessor{inner: proc, delay: cfg.delay}
	}
	svc := task.NewService(task.NewMemoryStorage(), proc)
	pool, err := task.NewPool(svc, cfg.workers, cfg.queue, task.WithTaskTimeout(cfg.taskTimeout))
	if err != nil {
		return err
	}
	srv := api.NewServer(cfg.addr, svc, pool, api.WithSubmitWait(cfg.submitWait), api.WithLogger(logger))

	// Ctrl+C (or SIGTERM) starts the graceful shutdown.
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	logger.Info("listening", "addr", cfg.addr, "workers", cfg.workers, "queue", cfg.queue,
		"task_timeout", cfg.taskTimeout, "submit_wait", cfg.submitWait)

	select {
	case err := <-serveErr: // for example: the port is already in use
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
		defer cancel()
		_ = pool.Shutdown(shutdownCtx) // do not leave the workers running
		return err
	case <-sigCtx.Done():
		stop() // a second Ctrl+C now kills the process immediately
	}

	logger.Info("shutting down", "timeout", cfg.shutdownTimeout)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown deadline expired, running tasks were canceled", "error", err)
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	logger.Info("stopped cleanly: all accepted tasks finished")
	return nil
}

// slowProcessor adds a delay before the real work. It is only for demos
// (flag -delay) and respects cancellation like any good processor.
type slowProcessor struct {
	inner task.Processor
	delay time.Duration
}

func (s slowProcessor) Validate(input int) error { return s.inner.Validate(input) }

func (s slowProcessor) Process(ctx context.Context, input int) (task.Result, error) {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
	return s.inner.Process(ctx, input)
}
