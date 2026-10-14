package task

import "fmt"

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

func (s *Service) Process(id int) (Task, error) {
	t, err := s.store.Get(id)
	if err != nil {
		return Task{}, err
	}

	if err := t.transition(StatusProcessing); err != nil {
		return Task{}, err
	}
	if err := s.store.Update(t); err != nil {
		return Task{}, err
	}

	res, err := s.proc.Process(t.Input)
	if err != nil {
		return Task{}, fmt.Errorf("task %d: processing failed: %w", id, err)
	}

	t.Result = &res
	if err := t.transition(StatusCompleted); err != nil {
		return Task{}, err
	}
	if err := s.store.Update(t); err != nil {
		return Task{}, err
	}
	return t.Clone(), nil
}
