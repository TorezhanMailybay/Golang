package task

import (
	"errors"
	"fmt"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

// allowedTransitions is the single source of truth for the lifecycle.
// queued -> pending exists only to roll back a submission when the queue is full.
var allowedTransitions = map[Status][]Status{
	StatusPending:    {StatusQueued, StatusProcessing},
	StatusQueued:     {StatusProcessing, StatusPending},
	StatusProcessing: {StatusCompleted, StatusFailed},
	StatusCompleted:  {},
	StatusFailed:     {},
}

var (
	ErrInvalidInput = errors.New("invalid input")
	ErrNotFound     = errors.New("task not found")
	ErrInvalidState = errors.New("invalid state transition")
)

type Result struct {
	IsPrime  bool
	Factors  []int
	DigitSum int
	Binary   string
}

type Task struct {
	ID     int
	Input  int
	Status Status
	Result *Result
	Error  string
}

func (s Status) CanTransitionTo(next Status) bool {
	for _, allowed := range allowedTransitions[s] {
		if allowed == next {
			return true
		}
	}
	return false
}

func (t *Task) transition(next Status) error {
	if !t.Status.CanTransitionTo(next) {
		return fmt.Errorf("task %d: %s -> %s: %w", t.ID, t.Status, next, ErrInvalidState)
	}
	t.Status = next
	return nil
}

func (t Task) Clone() Task {
	c := t
	if t.Result != nil {
		r := *t.Result
		r.Factors = append([]int(nil), t.Result.Factors...)
		c.Result = &r
	}
	return c
}
