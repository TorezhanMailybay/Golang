package task

import (
	"context"
	"errors"
	"fmt"
)

// Service holds only immutable fields (store and proc never change after
// construction), so it is safe to use from many goroutines at once.
type Service struct {
	store Storage
	proc  Processor
}

func NewService(store Storage, proc Processor) *Service {
	return &Service{store: store, proc: proc}
}

func (s *Service) Create(input int) (Task, error) {
	if err := s.proc.Validate(input); err != nil {
		return Task{}, err
	}
	return s.store.Add(Task{Input: input, Status: StatusPending})
}

func (s *Service) Get(id int) (Task, error) {
	return s.store.Get(id)
}

func (s *Service) List() []Task {
	return s.store.List()
}

// Discard removes a task that was created but never submitted to the pool.
// Only pending tasks can be discarded.
func (s *Service) Discard(id int) error {
	return s.store.DeletePending(id)
}

// Process runs a task synchronously in the calling goroutine (Checkpoint 1 API).
// The task fails if ctx is canceled or its deadline expires.
func (s *Service) Process(ctx context.Context, id int) (Task, error) {
	t, err := s.transition(id, StatusProcessing)
	if err != nil {
		return Task{}, err
	}
	return s.finish(ctx, t)
}

// transition changes the status atomically: the check "is this move allowed?"
// and the write happen under one storage lock. Of many goroutines calling
// transition(id, StatusProcessing) on the same task, exactly one succeeds.
func (s *Service) transition(id int, next Status) (Task, error) {
	return s.store.Modify(id, func(t *Task) error {
		return t.transition(next)
	})
}

// finish runs the processing logic WITHOUT holding any lock, then stores
// the outcome atomically: completed + result, or failed + reason.
//
// A canceled or timed-out task is never completed: even if the processor
// returned a result after ctx was done, the result is discarded and the task
// is marked failed. So "completed" always means "finished in time".
func (s *Service) finish(ctx context.Context, t Task) (Task, error) {
	res, err := s.proc.Process(ctx, t.Input)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		reason := failureReason(err)
		_, ferr := s.store.Modify(t.ID, func(x *Task) error {
			if terr := x.transition(StatusFailed); terr != nil {
				return terr
			}
			x.Error = reason
			return nil
		})
		if ferr != nil {
			return Task{}, ferr
		}
		return Task{}, fmt.Errorf("task %d: processing failed: %w", t.ID, err)
	}
	return s.store.Modify(t.ID, func(x *Task) error {
		if terr := x.transition(StatusCompleted); terr != nil {
			return terr
		}
		x.Result = &res
		return nil
	})
}

// failureReason is the text stored in Task.Error.
func failureReason(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "task timed out"
	case errors.Is(err, context.Canceled):
		return "task canceled"
	default:
		return err.Error()
	}
}

// run is what a pool worker does with a task ID taken from the queue.
// If the claim fails (someone else already took the task) it does nothing.
func (s *Service) run(ctx context.Context, id int) {
	t, err := s.transition(id, StatusProcessing)
	if err != nil {
		return
	}
	_, _ = s.finish(ctx, t)
}
