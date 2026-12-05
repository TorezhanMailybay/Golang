package task

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

// blocker never finishes on its own: it waits until its context is done.
type blocker struct {
	NumberProcessor
	started chan int
}

func newBlocker() blocker { return blocker{started: make(chan int, 64)} }

func (b blocker) Process(ctx context.Context, in int) (Result, error) {
	b.started <- in
	<-ctx.Done()
	return Result{}, ctx.Err()
}

// ignoresContext computes a normal result and never looks at ctx.
type ignoresContext struct{ NumberProcessor }

func (p ignoresContext) Process(_ context.Context, in int) (Result, error) {
	return p.NumberProcessor.Process(context.Background(), in)
}

func newPoolWith(t *testing.T, proc Processor, workers, capacity int, opts ...PoolOption) (*Service, *Pool) {
	t.Helper()
	svc := NewService(NewMemoryStorage(), proc)
	p, err := NewPool(svc, workers, capacity, opts...)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		_ = p.Shutdown(shutdownCtx)
	})
	return svc, p
}

func waitDone(t *testing.T, p *Pool) {
	t.Helper()
	select {
	case <-p.Done():
	case <-time.After(testTimeout):
		t.Fatal("workers did not exit")
	}
}

// waitForStatus waits until the task reaches the status. It spins on state the
// test can observe (no time.Sleep), and fails after a timeout.
func waitForStatus(t *testing.T, svc *Service, id int, want Status) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if got, err := svc.Get(id); err == nil && got.Status == want {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("task %d did not reach status %s", id, want)
}

func assertFailed(t *testing.T, svc *Service, id int, wantReason string) {
	t.Helper()
	got, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	if got.Status != StatusFailed {
		t.Errorf("task %d: Status = %s, want %s", id, got.Status, StatusFailed)
	}
	if got.Result != nil {
		t.Errorf("task %d: failed task must not have a result, got %+v", id, got.Result)
	}
	if got.Error != wantReason {
		t.Errorf("task %d: Error = %q, want %q", id, got.Error, wantReason)
	}
}

// fullPool returns a pool (2 workers, queue of 1) in this state: tasks 1 and 2
// are running (blocked on the gate), task 3 waits in the queue, task 4 is
// pending and does not fit.
func fullPool(t *testing.T) (*Service, *Pool, *gate, []int) {
	t.Helper()
	g := newGate()
	svc, p := newPool(t, g, 2, 1)
	ids := make([]int, 4)
	for i := range ids {
		ids[i] = mustCreate(t, svc, 12+i).ID
	}
	// One at a time: wait until a worker has taken the task out of the
	// (tiny) queue before submitting the next one.
	mustSubmit(t, p, ids[0])
	recvN(t, g.started, 1)
	mustSubmit(t, p, ids[1])
	recvN(t, g.started, 1)
	mustSubmit(t, p, ids[2])
	return svc, p, g, ids
}

func TestNumberProcessor_CanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := NumberProcessor{}.Process(ctx, 12)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if res.Binary != "" || res.Factors != nil {
		t.Errorf("canceled call returned a result: %+v", res)
	}
}

func TestPrimeFactors_StopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// 999999937 is prime: the loop would run ~31600 steps, but must stop at the first check.
	if _, err := primeFactors(ctx, 999_999_937); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestService_Process_ContextEnded(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()

	tests := []struct {
		name       string
		ctx        context.Context
		wantErr    error
		wantReason string
	}{
		{"canceled", canceled, context.Canceled, "task canceled"},
		{"deadline passed", expired, context.DeadlineExceeded, "task timed out"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The processor ignores ctx and "succeeds": the service must still
			// refuse to mark the task completed.
			svc := NewService(NewMemoryStorage(), ignoresContext{})
			tk := mustCreate(t, svc, 12)
			if _, err := svc.Process(tt.ctx, tk.ID); !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			assertFailed(t, svc, tk.ID, tt.wantReason)
		})
	}
}

func TestService_Discard(t *testing.T) {
	svc := newTestService()
	pending := mustCreate(t, svc, 12)
	done := mustCreate(t, svc, 97)
	if _, err := svc.Process(context.Background(), done.ID); err != nil {
		t.Fatalf("Process: %v", err)
	}

	if err := svc.Discard(pending.ID); err != nil {
		t.Fatalf("Discard(pending): %v", err)
	}
	if _, err := svc.Get(pending.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("discarded task still exists: err = %v", err)
	}
	if err := svc.Discard(done.ID); !errors.Is(err, ErrInvalidState) {
		t.Errorf("Discard(completed): err = %v, want ErrInvalidState", err)
	}
	assertCompleted(t, svc, done.ID, 97)
	if err := svc.Discard(999); !errors.Is(err, ErrNotFound) {
		t.Errorf("Discard(unknown): err = %v, want ErrNotFound", err)
	}
}

func TestNewPool_NegativeTaskTimeout(t *testing.T) {
	svc := NewService(NewMemoryStorage(), NumberProcessor{})
	if _, err := NewPool(svc, 2, 2, WithTaskTimeout(-time.Second)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("err = %v, want ErrInvalidConfig", err)
	}
}

func TestPool_TaskTimeout(t *testing.T) {
	b := newBlocker()
	svc, p := newPoolWith(t, b, 2, 4, WithTaskTimeout(20*time.Millisecond))
	a := mustCreate(t, svc, 12)
	c := mustCreate(t, svc, 97)
	mustSubmit(t, p, a.ID)
	mustSubmit(t, p, c.ID)

	shutdownWithTimeout(t, p) // returns once both tasks hit their deadline

	assertFailed(t, svc, a.ID, "task timed out")
	assertFailed(t, svc, c.ID, "task timed out")
}

func TestPool_TaskTimeout_FastTasksStillComplete(t *testing.T) {
	svc, p := newPoolWith(t, NumberProcessor{}, 2, 4, WithTaskTimeout(5*time.Second))
	tk := mustCreate(t, svc, 360)
	mustSubmit(t, p, tk.ID)
	shutdownWithTimeout(t, p)
	assertCompleted(t, svc, tk.ID, 360)
}

func TestPool_ShutdownGraceful(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 4)
	a := mustCreate(t, svc, 12)
	b := mustCreate(t, svc, 97)
	mustSubmit(t, p, a.ID)
	mustSubmit(t, p, b.ID)
	recvN(t, g.started, 2)
	g.open()

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	waitDone(t, p)
	assertCompleted(t, svc, a.ID, 12)
	assertCompleted(t, svc, b.ID, 97)
}

// When the deadline expires: Shutdown reports it, running tasks are canceled,
// queued ones are not run, and nothing stays queued or processing.
func TestPool_ShutdownDeadline_CancelsTasks(t *testing.T) {
	b := newBlocker()
	svc, p := newPoolWith(t, b, 2, 4)
	ids := make([]int, 4)
	for i := range ids {
		ids[i] = mustCreate(t, svc, 12+i).ID
		mustSubmit(t, p, ids[i])
	}
	recvN(t, b.started, 2) // two running, two waiting in the queue

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := p.Shutdown(ctx)
	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("err = %v, want ErrShutdownTimeout", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, should also match context.DeadlineExceeded", err)
	}

	waitDone(t, p) // all workers exited after the cancellation
	for _, id := range ids {
		assertFailed(t, svc, id, "task canceled")
	}
}

func TestPool_SubmitWait_SucceedsWhenRoomAppears(t *testing.T) {
	svc, p, g, ids := fullPool(t)

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- p.SubmitWait(ctx, ids[3]) }()

	g.open() // workers finish, take task 3 from the queue, and room appears
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("SubmitWait: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("SubmitWait did not return")
	}
	shutdownWithTimeout(t, p)
	for i, id := range ids {
		assertCompleted(t, svc, id, 12+i)
	}
}

func TestPool_SubmitWait_Timeout(t *testing.T) {
	svc, p, g, ids := fullPool(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := p.SubmitWait(ctx, ids[3])
	if !errors.Is(err, ErrQueueFull) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want ErrQueueFull and DeadlineExceeded", err)
	}
	if got, _ := svc.Get(ids[3]); got.Status != StatusPending {
		t.Errorf("Status = %s, want pending after a timed-out submit", got.Status)
	}
	g.open()
	shutdownWithTimeout(t, p)
}

func TestPool_SubmitWait_Canceled(t *testing.T) {
	svc, p, g, ids := fullPool(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.SubmitWait(ctx, ids[3])
	if !errors.Is(err, ErrQueueFull) || !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want ErrQueueFull and context.Canceled", err)
	}
	if got, _ := svc.Get(ids[3]); got.Status != StatusPending {
		t.Errorf("Status = %s, want pending after a canceled submit", got.Status)
	}
	g.open()
	shutdownWithTimeout(t, p)
}

func TestPool_SubmitWait_WokenByShutdown(t *testing.T) {
	svc, p, g, ids := fullPool(t)

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- p.SubmitWait(ctx, ids[3]) }()
	// SubmitWait marks the task queued before it waits, so this status proves
	// the submitter is now waiting for room in the full queue.
	waitForStatus(t, svc, ids[3], StatusQueued)

	p.StopAccepting() // must wake the blocked submitter, not wait for it
	select {
	case err := <-result:
		if !errors.Is(err, ErrPoolStopped) {
			t.Fatalf("err = %v, want ErrPoolStopped", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("blocked SubmitWait was not woken by shutdown")
	}
	if got, _ := svc.Get(ids[3]); got.Status != StatusPending {
		t.Errorf("Status = %s, want pending", got.Status)
	}
	g.open()
	shutdownWithTimeout(t, p)
	for _, id := range ids[:3] {
		if got, _ := svc.Get(id); got.Status != StatusCompleted {
			t.Errorf("accepted task %d: Status = %s, want completed", id, got.Status)
		}
	}
}

// The context given to SubmitWait only limits the wait. Canceling it after
// the task was accepted must not cancel the task.
func TestPool_SubmitContextDoesNotCancelAcceptedTask(t *testing.T) {
	g := newGate()
	svc, p := newPool(t, g, 2, 2)
	tk := mustCreate(t, svc, 360)

	ctx, cancel := context.WithCancel(context.Background())
	if err := p.SubmitWait(ctx, tk.ID); err != nil {
		t.Fatalf("SubmitWait: %v", err)
	}
	recvN(t, g.started, 1)
	cancel() // like an HTTP client that disconnects right after the 202
	g.open()

	shutdownWithTimeout(t, p)
	assertCompleted(t, svc, tk.ID, 360)
}
