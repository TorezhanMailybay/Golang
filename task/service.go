package task

import "fmt"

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

// Process runs a task synchronously in the calling goroutine (Checkpoint 1 API).
func (s *Service) Process(id int) (Task, error) {
	t, err := s.transition(id, StatusProcessing)
	if err != nil {
		return Task{}, err
	}
	return s.finish(t)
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
// the outcome (completed + result, or failed + error) atomically.
func (s *Service) finish(t Task) (Task, error) {
	res, err := s.proc.Process(t.Input)
	if err != nil {
		_, ferr := s.store.Modify(t.ID, func(x *Task) error {
			if err := x.transition(StatusFailed); err != nil {
				return err
			}
			x.Error = err.Error()
			return nil
		})
		if ferr != nil {
			return Task{}, ferr
		}
		return Task{}, fmt.Errorf("task %d: processing failed: %w", t.ID, err)
	}
	return s.store.Modify(t.ID, func(x *Task) error {
		if err := x.transition(StatusCompleted); err != nil {
			return err
		}
		x.Result = &res
		return nil
	})
}

// run is what a pool worker does with a task ID taken from the queue.
// If the claim fails (someone else already took the task) it does nothing.
func (s *Service) run(id int) {
	t, err := s.transition(id, StatusProcessing)
	if err != nil {
		return
	}
	_, _ = s.finish(t)
}
