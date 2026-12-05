package task

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func newTestService() *Service {
	return NewService(NewMemoryStorage(), NumberProcessor{})
}

func TestCreate_Success(t *testing.T) {
	s := newTestService()
	got, err := s.Create(12)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ID == 0 {
		t.Error("expected non-zero ID")
	}
	if got.Input != 12 {
		t.Errorf("Input = %d, want 12", got.Input)
	}
	if got.Status != StatusPending {
		t.Errorf("Status = %s, want %s", got.Status, StatusPending)
	}
	if got.Result != nil {
		t.Error("Result must be nil before processing")
	}
}

func TestCreate_InvalidInput(t *testing.T) {
	tests := []struct {
		name  string
		input int
	}{
		{"zero", 0},
		{"one", 1},
		{"negative", -5},
		{"too large", MaxInput + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestService()
			_, err := s.Create(tt.input)
			if !errors.Is(err, ErrInvalidInput) {
				t.Errorf("err = %v, want ErrInvalidInput", err)
			}
			if n := len(s.List()); n != 0 {
				t.Errorf("invalid task was stored, %d tasks in storage", n)
			}
		})
	}
}

func TestGet_Success(t *testing.T) {
	s := newTestService()
	created, _ := s.Create(7)
	got, err := s.Get(created.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(got, created) {
		t.Errorf("got %+v, want %+v", got, created)
	}
}

func TestGet_NotFound(t *testing.T) {
	s := newTestService()
	_, err := s.Get(42)
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestProcess_Success(t *testing.T) {
	s := newTestService()
	created, _ := s.Create(12)

	done, err := s.Process(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if done.Status != StatusCompleted {
		t.Errorf("Status = %s, want %s", done.Status, StatusCompleted)
	}
	if done.Result == nil {
		t.Fatal("Result is nil")
	}

	stored, _ := s.Get(created.ID)
	if stored.Status != StatusCompleted || stored.Result == nil {
		t.Errorf("stored task not updated: %+v", stored)
	}
	want := Result{IsPrime: false, Factors: []int{2, 2, 3}, DigitSum: 3, Binary: "1100"}
	if !reflect.DeepEqual(*stored.Result, want) {
		t.Errorf("stored result = %+v, want %+v", *stored.Result, want)
	}
}

func TestProcess_NotFound(t *testing.T) {
	s := newTestService()
	_, err := s.Process(context.Background(), 1)
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestProcess_InvalidTransition(t *testing.T) {
	s := newTestService()
	created, _ := s.Create(10)
	if _, err := s.Process(context.Background(), created.ID); err != nil {
		t.Fatalf("first Process failed: %v", err)
	}
	_, err := s.Process(context.Background(), created.ID)
	if !errors.Is(err, ErrInvalidState) {
		t.Errorf("err = %v, want ErrInvalidState", err)
	}
}

func TestMultipleIndependentTasks(t *testing.T) {
	s := newTestService()
	inputs := []int{12, 97, 100}
	ids := make([]int, 0, len(inputs))
	seen := map[int]bool{}

	for _, in := range inputs {
		created, err := s.Create(in)
		if err != nil {
			t.Fatalf("Create(%d): %v", in, err)
		}
		if seen[created.ID] {
			t.Fatalf("duplicate ID %d", created.ID)
		}
		seen[created.ID] = true
		ids = append(ids, created.ID)
	}

	// Process only the first and the last one.
	for _, i := range []int{0, 2} {
		if _, err := s.Process(context.Background(), ids[i]); err != nil {
			t.Fatalf("Process: %v", err)
		}
	}

	wantResults := map[int]Result{
		12:  {IsPrime: false, Factors: []int{2, 2, 3}, DigitSum: 3, Binary: "1100"},
		100: {IsPrime: false, Factors: []int{2, 2, 5, 5}, DigitSum: 1, Binary: "1100100"},
	}
	for i, in := range inputs {
		got, _ := s.Get(ids[i])
		if got.Input != in {
			t.Errorf("task %d: Input = %d, want %d", got.ID, got.Input, in)
		}
		if want, processed := wantResults[in]; processed {
			if got.Status != StatusCompleted || got.Result == nil || !reflect.DeepEqual(*got.Result, want) {
				t.Errorf("task %d (input %d): got %+v", got.ID, in, got)
			}
		} else if got.Status != StatusPending || got.Result != nil {
			t.Errorf("task %d (input %d) must stay pending, got %+v", got.ID, in, got)
		}
	}
	if n := len(s.List()); n != len(inputs) {
		t.Errorf("List len = %d, want %d", n, len(inputs))
	}
}

func TestStoredTaskIsolatedFromCaller(t *testing.T) {
	s := newTestService()
	created, _ := s.Create(12)
	created.Input = 999
	got, _ := s.Get(created.ID)
	if got.Input != 12 {
		t.Errorf("storage was modified through a copy: Input = %d", got.Input)
	}
}

func TestNumberProcessor_Process(t *testing.T) {
	tests := []struct {
		name  string
		input int
		want  Result
	}{
		{"smallest prime", 2, Result{true, []int{2}, 2, "10"}},
		{"composite", 12, Result{false, []int{2, 2, 3}, 3, "1100"}},
		{"prime", 97, Result{true, []int{97}, 16, "1100001"}},
		{"square", 100, Result{false, []int{2, 2, 5, 5}, 1, "1100100"}},
		{"million", 1_000_000, Result{false, []int{2, 2, 2, 2, 2, 2, 5, 5, 5, 5, 5, 5}, 1, "11110100001001000000"}},
		{"large prime", 999_999_937, Result{true, []int{999_999_937}, 73, "111011100110101100100111000001"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NumberProcessor{}.Process(context.Background(), tt.input)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestStatus_CanTransitionTo(t *testing.T) {
	tests := []struct {
		from, to Status
		want     bool
	}{
		{StatusPending, StatusProcessing, true},
		{StatusProcessing, StatusCompleted, true},
		{StatusPending, StatusCompleted, false},
		{StatusCompleted, StatusProcessing, false},
		{StatusCompleted, StatusPending, false},
	}
	for _, tt := range tests {
		if got := tt.from.CanTransitionTo(tt.to); got != tt.want {
			t.Errorf("%s -> %s: got %v, want %v", tt.from, tt.to, got, tt.want)
		}
	}
}
