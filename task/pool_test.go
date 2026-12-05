package task

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTimeout = 5 * time.Second

// gate is a processor that reports when a worker starts a task and then
// waits until the test opens the gate. It lets tests control exactly what the
// workers are doing, without time.Sleep.
type gate struct {
	NumberProcessor
	started chan int
	release chan struct{}
	once    sync.Once
}

func newGate() *gate {
	return &gate{started: make(chan int, 64), release: make(chan struct{})}
}

func (g *gate) Process(ctx context.Context, in int) (Result, error) {
	g.started <- in
	<-g.release
	return g.NumberProcessor.Process(ctx, in)
}

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

// counting records how many Process calls run at the same time.
type counting struct {
	NumberProcessor
	cur atomic.Int32
	max atomic.Int32
}

func (c *counting) Process(ctx context.Context, in int) (Result, error) {
	n := c.cur.Add(1)
	defer c.cur.Add(-1)
	for {
		m := c.max.Load()
		if n <= m || c.max.CompareAndSwap(m, n) {
			break
		}
	}
	return c.NumberProcessor.Process(ctx, in)
}

type failing struct{ NumberProcessor }

func (failing) Process(context.Context, int) (Result, error) { return Result{}, errors.New("boom") }

func newPool(t *testing.T, proc Processor, workers, capacity int) (*Service, *Pool) {
	t.Helper()
	svc := NewService(NewMemoryStorage(), proc)
	p, err := NewPool(svc, workers, capacity)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	if g, ok := proc.(*gate); ok {
		// Cleanups run last-in-first-out, so this one runs BEFORE Shutdown:
		// workers are never left blocked on a gate when a test fails early.
		t.Cleanup(g.open)
	}
	return svc, p
}

func mustCreate(t *testing.T, svc *Service, input int) Task {
	t.Helper()
	tk, err := svc.Create(input)
	if err != nil {
		t.Fatalf("Create(%d): %v", input, err)
	}
	return tk
}

func mustSubmit(t *testing.T, p *Pool, id int) {
	t.Helper()
	if err := p.Submit(id); err != nil {
		t.Fatalf("Submit(%d): %v", id, err)
	}
}

func recvN(t *testing.T, ch <-chan int, n int) []int {
	t.Helper()
	got := make([]int, 0, n)
	for len(got) < n {
		select {
		case v := <-ch:
			got = append(got, v)
		case <-time.After(testTimeout):
			t.Fatalf("timeout: received %d of %d signals", len(got), n)
		}
	}
	return got
}

func shutdownWithTimeout(t *testing.T, p *Pool) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = p.Shutdown(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Shutdown did not finish: workers are stuck")
	}
}

func wantResult(t *testing.T, input int) Result {
	t.Helper()
	r, err := NumberProcessor{}.Process(context.Background(), input)
	if err != nil {
		t.Fatalf("reference result for %d: %v", input, err)
	}
	return r
}

func assertCompleted(t *testing.T, svc *Service, id, input int) {
	t.Helper()
	got, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	if got.Status != StatusCompleted {
		t.Errorf("task %d: Status = %s, want %s", id, got.Status, StatusCompleted)
		return
	}
	if got.Input != input {
		t.Errorf("task %d: Input = %d, want %d", id, got.Input, input)
	}
	if got.Result == nil || !reflect.DeepEqual(*got.Result, wantResult(t, input)) {
		t.Errorf("task %d (input %d): wrong result %+v", id, input, got.Result)
	}
}

func TestNewPool_Config(t *testing.T) {
	tests := []struct {
		name     string
		workers  int
		capacity int
		wantErr  bool
	}{
		{"zero workers", 0, 5, true},
		{"one worker", 1, 5, true},
		{"zero capacity", 2, 0, true},
		{"negative capacity", 2, -1, true},
		{"minimum valid", 2, 1, false},
		{"typical", 4, 16, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := NewService(NewMemoryStorage(), NumberProcessor{})
			p, err := NewPool(svc, tt.workers, tt.capacity)
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("err = %v, want ErrInvalidConfig", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := cap(p.queue); got != tt.capacity {
				t.Errorf("queue capacity = %d, want %d", got, tt.capacity)
			}
			shutdownWithTimeout(t, p)
		})
	}
}

func TestPool_ProcessesMultipleTasks(t *testing.T) {
	svc, p := newPool(t, NumberProcessor{}, 3, 16)
	inputs := []int{12, 97, 100, 2, 1_000_000, 999_999_937, 81, 7919}
	ids := make([]int, len(inputs))
	for i, in := range inputs {
		ids[i] = mustCreate(t, svc, in).ID
		mustSubmit(t, p, ids[i])
	}
	shutdownWithTimeout(t, p) // waits until every accepted task is done
	for i, in := range inputs {
		assertCompleted(t, svc, ids[i], in)
	}
}

func TestPool_SubmitDoesNotWaitForProcessing(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 4)
	tk := mustCreate(t, svc, 12)

	mustSubmit(t, p, tk.ID) // returns although the processor is still blocked on the gate
	recvN(t, g.started, 1)

	got, _ := svc.Get(tk.ID)
	if got.Status != StatusProcessing || got.Result != nil {
		t.Fatalf("while worker is busy: %+v, want processing without result", got)
	}

	g.open()
	shutdownWithTimeout(t, p)
	assertCompleted(t, svc, tk.ID, 12)
}

func TestPool_SubmitInput(t *testing.T) {
	svc, p := newPool(t, NumberProcessor{}, 2, 4)
	tk, err := p.SubmitInput(30)
	if err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	if tk.Status != StatusQueued && tk.Status != StatusProcessing && tk.Status != StatusCompleted {
		t.Errorf("Status = %s after submit", tk.Status)
	}
	if _, err := p.SubmitInput(1); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("err = %v, want ErrInvalidInput", err)
	}
	shutdownWithTimeout(t, p)
	assertCompleted(t, svc, tk.ID, 30)
	if n := len(svc.List()); n != 1 {
		t.Errorf("invalid input was stored: %d tasks", n)
	}
}

// Both workers must be inside Process at the same moment. Neither is released
// until both have started, so this is impossible without real overlap.
func TestPool_TasksRunConcurrently(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 4)
	a := mustCreate(t, svc, 12)
	b := mustCreate(t, svc, 97)
	mustSubmit(t, p, a.ID)
	mustSubmit(t, p, b.ID)

	started := recvN(t, g.started, 2)
	if started[0] == started[1] {
		t.Fatalf("same task started twice: %v", started)
	}
	for _, id := range []int{a.ID, b.ID} {
		got, _ := svc.Get(id)
		if got.Status != StatusProcessing {
			t.Errorf("task %d: Status = %s, want processing", id, got.Status)
		}
	}

	g.open()
	shutdownWithTimeout(t, p)
	assertCompleted(t, svc, a.ID, 12)
	assertCompleted(t, svc, b.ID, 97)
}

func TestPool_NeverExceedsWorkerLimit(t *testing.T) {
	const workers, tasks = 3, 30
	c := &counting{}
	svc, p := newPool(t, c, workers, tasks)
	inputs := make([]int, tasks)
	ids := make([]int, tasks)
	for i := range inputs {
		inputs[i] = 999_999_937 - i*2 // large numbers, so Process takes a moment
		ids[i] = mustCreate(t, svc, inputs[i]).ID
		mustSubmit(t, p, ids[i])
	}
	shutdownWithTimeout(t, p)
	if m := c.max.Load(); m > workers {
		t.Errorf("max concurrent Process calls = %d, limit is %d workers", m, workers)
	}
	for i := range ids {
		assertCompleted(t, svc, ids[i], inputs[i])
	}
}

func TestPool_Submit_InvalidOperations(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 4)

	if err := p.Submit(999); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown task: err = %v, want ErrNotFound", err)
	}

	busy := mustCreate(t, svc, 12)
	mustSubmit(t, p, busy.ID)
	recvN(t, g.started, 1) // now processing
	if err := p.Submit(busy.ID); !errors.Is(err, ErrInvalidState) {
		t.Errorf("processing task: err = %v, want ErrInvalidState", err)
	}
	if got, _ := svc.Get(busy.ID); got.Status != StatusProcessing {
		t.Errorf("duplicate submit changed status to %s", got.Status)
	}

	g.open()
	shutdownWithTimeout(t, p)
}

func TestPool_Submit_CompletedTask(t *testing.T) {
	svc, p := newPool(t, NumberProcessor{}, 2, 4)
	tk := mustCreate(t, svc, 12)
	if _, err := svc.Process(context.Background(), tk.ID); err != nil { // finish it synchronously
		t.Fatalf("Process: %v", err)
	}
	if err := p.Submit(tk.ID); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("err = %v, want ErrInvalidState", err)
	}
	assertCompleted(t, svc, tk.ID, 12)
}

func TestPool_QueueFull(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 2)
	inputs := []int{2, 3, 4, 5, 6}
	ids := make([]int, len(inputs))
	for i, in := range inputs {
		ids[i] = mustCreate(t, svc, in).ID
	}

	// Occupy both workers.
	mustSubmit(t, p, ids[0])
	mustSubmit(t, p, ids[1])
	recvN(t, g.started, 2)

	// Fill the queue (capacity 2).
	mustSubmit(t, p, ids[2])
	mustSubmit(t, p, ids[3])
	if got, _ := svc.Get(ids[2]); got.Status != StatusQueued {
		t.Errorf("waiting task: Status = %s, want queued", got.Status)
	}

	// One more does not fit: error, and the task must stay a clean pending task.
	if err := p.Submit(ids[4]); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("err = %v, want ErrQueueFull", err)
	}
	if got, _ := svc.Get(ids[4]); got.Status != StatusPending || got.Result != nil {
		t.Errorf("rejected task: %+v, want clean pending", got)
	}

	// A task that is already waiting cannot be submitted again.
	if err := p.Submit(ids[2]); !errors.Is(err, ErrInvalidState) {
		t.Errorf("queued task: err = %v, want ErrInvalidState", err)
	}

	// After workers take the queued tasks there is room again: retry succeeds.
	g.open()
	recvN(t, g.started, 2)
	mustSubmit(t, p, ids[4])
	recvN(t, g.started, 1)

	shutdownWithTimeout(t, p)
	for i, in := range inputs {
		assertCompleted(t, svc, ids[i], in)
	}
}

func TestPool_Shutdown(t *testing.T) {
	svc, p := newPool(t, NumberProcessor{}, 2, 16)
	inputs := []int{12, 97, 100, 2, 81, 7919}
	ids := make([]int, len(inputs))
	for i, in := range inputs {
		ids[i] = mustCreate(t, svc, in).ID
		mustSubmit(t, p, ids[i])
	}

	shutdownWithTimeout(t, p)

	// Nothing accepted was lost.
	for i, in := range inputs {
		assertCompleted(t, svc, ids[i], in)
	}
	// The queue is closed and empty: every worker has left its loop.
	if _, open := <-p.queue; open {
		t.Error("queue is still open or still holds tasks after Shutdown")
	}

	// New submissions are rejected and the task is left untouched.
	late := mustCreate(t, svc, 50)
	if err := p.Submit(late.ID); !errors.Is(err, ErrPoolStopped) {
		t.Errorf("err = %v, want ErrPoolStopped", err)
	}
	if got, _ := svc.Get(late.ID); got.Status != StatusPending {
		t.Errorf("rejected task: Status = %s, want pending", got.Status)
	}
	if _, err := p.SubmitInput(11); !errors.Is(err, ErrPoolStopped) {
		t.Errorf("SubmitInput after shutdown: err = %v, want ErrPoolStopped", err)
	}

	// Second Shutdown is a harmless no-op.
	shutdownWithTimeout(t, p)
}

func TestPool_ShutdownWaitsForRunningTasks(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 4)
	a := mustCreate(t, svc, 12)
	b := mustCreate(t, svc, 97)
	mustSubmit(t, p, a.ID)
	mustSubmit(t, p, b.ID)
	recvN(t, g.started, 2)

	done := make(chan struct{})
	go func() {
		_ = p.Shutdown(context.Background())
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("Shutdown returned while tasks were still running")
	case <-time.After(50 * time.Millisecond):
	}

	g.open()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Shutdown did not return after tasks finished")
	}
	assertCompleted(t, svc, a.ID, 12)
	assertCompleted(t, svc, b.ID, 97)
}

// Submit and Shutdown race each other. Whatever the interleaving: no panic,
// every accepted task completes, every rejected task stays pending.
func TestPool_ConcurrentSubmitAndShutdown(t *testing.T) {
	const submitters = 40
	svc, p := newPool(t, NumberProcessor{}, 4, 8)

	type outcome struct {
		id    int
		input int
		err   error
	}
	results := make(chan outcome, submitters)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < submitters; i++ {
		input := 1000 + i
		tk := mustCreate(t, svc, input) // created here, not in the goroutine: t.Fatal is only allowed in the test goroutine
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- outcome{id: tk.ID, input: input, err: p.Submit(tk.ID)}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_ = p.Shutdown(context.Background())
	}()

	close(start)
	wg.Wait()
	close(results)
	shutdownWithTimeout(t, p)

	accepted := 0
	for r := range results {
		switch {
		case r.err == nil:
			accepted++
			assertCompleted(t, svc, r.id, r.input)
		case errors.Is(r.err, ErrPoolStopped), errors.Is(r.err, ErrQueueFull):
			got, _ := svc.Get(r.id)
			if got.Status != StatusPending || got.Result != nil {
				t.Errorf("rejected task %d: %+v, want clean pending", r.id, got)
			}
		default:
			t.Errorf("unexpected error: %v", r.err)
		}
	}
	t.Logf("accepted %d of %d submissions", accepted, submitters)
}

// Readers hammer Get and List while workers write. Run with -race.
func TestPool_ConcurrentReadsWhileProcessing(t *testing.T) {
	const tasks = 20
	svc, p := newPool(t, NumberProcessor{}, 4, tasks)
	inputs := make([]int, tasks)
	ids := make([]int, tasks)
	for i := range ids {
		inputs[i] = 999_999_000 + i
		ids[i] = mustCreate(t, svc, inputs[i]).ID
	}

	var stop atomic.Bool
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for !stop.Load() {
				for i, id := range ids {
					got, err := svc.Get(id)
					if err != nil {
						t.Errorf("Get(%d): %v", id, err)
						return
					}
					if got.Input != inputs[i] {
						t.Errorf("task %d: Input = %d, want %d", id, got.Input, inputs[i])
					}
					if got.Status == StatusCompleted && got.Result == nil {
						t.Errorf("task %d completed without a result", id)
					}
					if got.Status != StatusCompleted && got.Result != nil {
						t.Errorf("task %d has a result in status %s", id, got.Status)
					}
				}
				_ = svc.List()
			}
		}()
	}

	for _, id := range ids {
		mustSubmit(t, p, id)
	}
	shutdownWithTimeout(t, p)
	stop.Store(true)
	readers.Wait()

	for i, id := range ids {
		assertCompleted(t, svc, id, inputs[i])
	}
}

// Many goroutines try to claim the same task: exactly one may win.
func TestService_TransitionIsAtomic(t *testing.T) {
	svc := NewService(NewMemoryStorage(), NumberProcessor{})
	tk := mustCreate(t, svc, 12)

	const claimers = 50
	var wins, losses atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < claimers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := svc.transition(tk.ID, StatusProcessing)
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrInvalidState):
				losses.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || losses.Load() != claimers-1 {
		t.Errorf("wins = %d, losses = %d, want 1 and %d", wins.Load(), losses.Load(), claimers-1)
	}
}

func TestPool_ProcessingFailure(t *testing.T) {
	svc, p := newPool(t, failing{}, 2, 4)
	tk := mustCreate(t, svc, 12)
	mustSubmit(t, p, tk.ID)
	shutdownWithTimeout(t, p)

	got, _ := svc.Get(tk.ID)
	if got.Status != StatusFailed {
		t.Errorf("Status = %s, want %s", got.Status, StatusFailed)
	}
	if got.Result != nil {
		t.Errorf("failed task must not have a result, got %+v", got.Result)
	}
	if got.Error != "boom" {
		t.Errorf("Error = %q, want %q", got.Error, "boom")
	}
}

func TestService_Process_FailureMarksFailed(t *testing.T) {
	svc := NewService(NewMemoryStorage(), failing{})
	tk := mustCreate(t, svc, 12)
	if _, err := svc.Process(context.Background(), tk.ID); err == nil {
		t.Fatal("expected an error")
	}
	if got, _ := svc.Get(tk.ID); got.Status != StatusFailed {
		t.Errorf("Status = %s, want %s", got.Status, StatusFailed)
	}
	if _, err := svc.Process(context.Background(), tk.ID); !errors.Is(err, ErrInvalidState) {
		t.Errorf("reprocessing a failed task: err = %v, want ErrInvalidState", err)
	}
}

func TestStatus_CanTransitionTo_Concurrent(t *testing.T) {
	tests := []struct {
		from, to Status
		want     bool
	}{
		{StatusPending, StatusQueued, true},
		{StatusQueued, StatusProcessing, true},
		{StatusQueued, StatusPending, true}, // rollback when the queue is full
		{StatusProcessing, StatusCompleted, true},
		{StatusProcessing, StatusFailed, true},
		{StatusPending, StatusCompleted, false},
		{StatusQueued, StatusCompleted, false},
		{StatusProcessing, StatusQueued, false},
		{StatusProcessing, StatusPending, false},
		{StatusCompleted, StatusQueued, false},
		{StatusFailed, StatusProcessing, false},
		{StatusFailed, StatusCompleted, false},
	}
	for _, tt := range tests {
		if got := tt.from.CanTransitionTo(tt.to); got != tt.want {
			t.Errorf("%s -> %s: got %v, want %v", tt.from, tt.to, got, tt.want)
		}
	}
}
