package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrQueueFull       = errors.New("queue is full")
	ErrPoolStopped     = errors.New("worker pool is stopped")
	ErrInvalidConfig   = errors.New("invalid pool configuration")
	ErrShutdownTimeout = errors.New("shutdown deadline exceeded")
)

// MinWorkers is the smallest allowed number of worker goroutines.
const MinWorkers = 2

// PoolOption configures optional pool behavior.
type PoolOption func(*Pool)

// WithTaskTimeout limits how long one task may run. A task that takes longer
// is canceled through its context and ends as failed ("task timed out").
// Zero (the default) means no limit.
func WithTaskTimeout(d time.Duration) PoolOption {
	return func(p *Pool) { p.taskTimeout = d }
}

// Pool is a fixed set of worker goroutines fed by a bounded channel of task IDs.
//
// Ownership:
//   - the queue channel is created by NewPool, written only by Submit and
//     closed only by StopAccepting (the single closer);
//   - workers only read from it;
//   - task data lives in the Storage and is never shared by pointer.
//
// Contexts:
//   - base is owned by the pool. Every task runs with a context derived from
//     base (plus an optional timeout), never from an HTTP request. So an
//     HTTP client that disconnects cannot cancel a task that was accepted.
//   - base is canceled when all workers have exited, or earlier when a
//     Shutdown deadline expires (this aborts running tasks).
//
// mu makes Submit and StopAccepting safe against each other: Submit holds the
// read lock while it sends, StopAccepting takes the write lock to set stopped
// and close the channel, so a send on a closed channel is impossible. A Submit
// that waits for room is woken through the stopping channel (closed BEFORE the
// write lock is requested), so it never keeps shutdown waiting.
type Pool struct {
	svc         *Service
	queue       chan int
	taskTimeout time.Duration

	base       context.Context
	cancelBase context.CancelFunc

	mu       sync.RWMutex
	stopped  bool
	stopOnce sync.Once
	stopping chan struct{} // closed when shutdown begins
	wg       sync.WaitGroup
	done     chan struct{} // closed when every worker has exited
}

// NewPool starts `workers` goroutines and a queue with room for `capacity`
// waiting tasks.
func NewPool(svc *Service, workers, capacity int, opts ...PoolOption) (*Pool, error) {
	if workers < MinWorkers {
		return nil, fmt.Errorf("%w: need at least %d workers, got %d", ErrInvalidConfig, MinWorkers, workers)
	}
	if capacity < 1 {
		return nil, fmt.Errorf("%w: queue capacity must be at least 1, got %d", ErrInvalidConfig, capacity)
	}
	p := &Pool{
		svc:      svc,
		queue:    make(chan int, capacity),
		stopping: make(chan struct{}),
		done:     make(chan struct{}),
	}
	for _, opt := range opts {
		opt(p)
	}
	if p.taskTimeout < 0 {
		return nil, fmt.Errorf("%w: task timeout must not be negative, got %s", ErrInvalidConfig, p.taskTimeout)
	}
	p.base, p.cancelBase = context.WithCancel(context.Background())
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p, nil
}

// worker lives until the queue is closed AND drained, so every accepted task
// is taken (and, unless canceled, processed).
func (p *Pool) worker() {
	defer p.wg.Done()
	for id := range p.queue {
		p.runTask(id)
	}
}

func (p *Pool) runTask(id int) {
	ctx := p.base
	if p.taskTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(p.base, p.taskTimeout)
		defer cancel()
	}
	p.svc.run(ctx, id)
}

// Submit puts an existing pending task into the queue and returns immediately.
// It never waits for processing and never blocks on a full queue:
//   - pool stopped        -> ErrPoolStopped
//   - unknown task        -> ErrNotFound
//   - not pending         -> ErrInvalidState
//   - queue full          -> ErrQueueFull (task goes back to pending)
func (p *Pool) Submit(id int) error {
	return p.submit(context.Background(), id, false)
}

// SubmitWait is like Submit, but when the queue is full it waits for room
// until ctx is done. If ctx ends first (timeout or cancellation) the result
// is an error matching both ErrQueueFull and ctx.Err(), and the task goes back
// to pending. If shutdown begins while waiting, it returns ErrPoolStopped.
func (p *Pool) SubmitWait(ctx context.Context, id int) error {
	return p.submit(ctx, id, true)
}

func (p *Pool) submit(ctx context.Context, id int, wait bool) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.stopped {
		return fmt.Errorf("task %d: %w", id, ErrPoolStopped)
	}
	// Mark queued BEFORE sending, atomically. This claims the submission, so two
	// concurrent Submit calls for the same task cannot both enqueue it.
	if _, err := p.svc.transition(id, StatusQueued); err != nil {
		return err
	}
	if err := p.enqueue(ctx, id, wait); err != nil {
		if _, rerr := p.svc.transition(id, StatusPending); rerr != nil {
			return fmt.Errorf("task %d: rollback after %v failed: %w", id, err, rerr)
		}
		return err
	}
	return nil
}

func (p *Pool) enqueue(ctx context.Context, id int, wait bool) error {
	select {
	case p.queue <- id:
		return nil
	default:
	}
	if !wait {
		return fmt.Errorf("task %d: %w", id, ErrQueueFull)
	}
	select {
	case p.queue <- id:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("task %d: %w: %w", id, ErrQueueFull, ctx.Err())
	case <-p.stopping:
		return fmt.Errorf("task %d: %w", id, ErrPoolStopped)
	}
}

// SubmitInput creates a task and submits it. If submission fails the task
// still exists in the pending state and is returned together with the error.
func (p *Pool) SubmitInput(input int) (Task, error) {
	t, err := p.svc.Create(input)
	if err != nil {
		return Task{}, err
	}
	if err := p.Submit(t.ID); err != nil {
		return t, err
	}
	return p.svc.Get(t.ID)
}

// StopAccepting begins shutdown without waiting: new submissions are rejected
// with ErrPoolStopped, submissions waiting for queue room are woken up, and the
// queue is closed so workers finish what was already accepted and then exit.
// Safe to call many times and from many goroutines.
func (p *Pool) StopAccepting() {
	// Wake waiting submitters first. They hold the read lock, and the write
	// lock below would otherwise wait for them.
	p.stopOnce.Do(func() { close(p.stopping) })

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	close(p.queue)
	go func() {
		p.wg.Wait()
		p.cancelBase() // release the context; all workers are gone
		close(p.done)
	}()
}

// Done is closed when every worker goroutine has exited.
func (p *Pool) Done() <-chan struct{} {
	return p.done
}

// Shutdown stops accepting tasks and waits for the workers to finish the
// accepted ones, but not longer than ctx allows.
//
// If ctx expires first, the running tasks are canceled through their
// contexts and Shutdown returns an error matching ErrShutdownTimeout (and
// ctx.Err()). Canceled and still-queued tasks end as failed, so no task is
// left queued or processing. Shutdown does not wait for that cleanup; use
// Done to wait for the workers to exit. Calling Shutdown again is safe.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.StopAccepting()
	select {
	case <-p.done:
		return nil
	default:
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.cancelBase()
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}
