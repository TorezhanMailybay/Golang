package task

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrQueueFull     = errors.New("queue is full")
	ErrPoolStopped   = errors.New("worker pool is stopped")
	ErrInvalidConfig = errors.New("invalid pool configuration")
)

// MinWorkers is the smallest allowed number of worker goroutines.
const MinWorkers = 2

// Pool is a fixed set of worker goroutines fed by a bounded channel of task IDs.
//
// Ownership:
//   - the queue channel is created by NewPool, written only by Submit and
//     closed only by Shutdown (the single closer);
//   - workers only read from it;
//   - task data lives in the Storage and is never shared by pointer.
//
// mu makes Submit and Shutdown safe against each other: Submit holds the read
// lock while it sends, Shutdown takes the write lock to set stopped and close
// the channel, so a send on a closed channel is impossible. Submit never
// blocks while holding the lock (non-blocking send), so Shutdown cannot be
// stuck behind a blocked Submit.
type Pool struct {
	svc     *Service
	queue   chan int
	mu      sync.RWMutex
	stopped bool
	wg      sync.WaitGroup
}

// NewPool starts `workers` goroutines and a queue with room for `capacity`
// waiting tasks.
func NewPool(svc *Service, workers, capacity int) (*Pool, error) {
	if workers < MinWorkers {
		return nil, fmt.Errorf("%w: need at least %d workers, got %d", ErrInvalidConfig, MinWorkers, workers)
	}
	if capacity < 1 {
		return nil, fmt.Errorf("%w: queue capacity must be at least 1, got %d", ErrInvalidConfig, capacity)
	}
	p := &Pool{svc: svc, queue: make(chan int, capacity)}
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p, nil
}

// worker lives until the queue is closed AND drained, so every accepted task is processed.
func (p *Pool) worker() {
	defer p.wg.Done()
	for id := range p.queue {
		p.svc.run(id)
	}
}

// Submit puts an existing pending task into the queue and returns immediately.
// It never waits for processing and never blocks on a full queue:
//   - pool stopped        -> ErrPoolStopped
//   - unknown task        -> ErrNotFound
//   - not pending         -> ErrInvalidState
//   - queue full          -> ErrQueueFull (task goes back to pending)
func (p *Pool) Submit(id int) error {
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
	select {
	case p.queue <- id:
		return nil
	default:
		if _, err := p.svc.transition(id, StatusPending); err != nil {
			return fmt.Errorf("task %d: rollback after full queue failed: %w", id, err)
		}
		return fmt.Errorf("task %d: %w", id, ErrQueueFull)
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

// Shutdown stops accepting tasks, lets the workers finish everything already
// queued, and waits until all workers have exited. Safe to call many times
// and from many goroutines.
func (p *Pool) Shutdown() {
	p.mu.Lock()
	if !p.stopped {
		p.stopped = true
		close(p.queue)
	}
	p.mu.Unlock()
	p.wg.Wait()
}
