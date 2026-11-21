package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"

	"sis/task"
)

var stdin = bufio.NewReader(os.Stdin)

func pause() {
	fmt.Print("\n[Press Enter for the next step] ")
	_, _ = stdin.ReadString('\n')
	fmt.Println()
}

func step(title string, explanation ...string) {
	fmt.Println("==================================================")
	fmt.Println(title)
	fmt.Println("==================================================")
	for _, line := range explanation {
		fmt.Println("  " + line)
	}
	fmt.Println()
}

func say(format string, args ...any) {
	fmt.Printf("  >> "+format+"\n", args...)
}

func printStorage(svc *task.Service) {
	fmt.Println("Storage now contains:")
	tasks := svc.List()
	if len(tasks) == 0 {
		fmt.Println("  (empty)")
		return
	}
	for _, t := range tasks {
		if t.Result == nil {
			fmt.Printf("  id=%d input=%-4d status=%-10s result=none\n", t.ID, t.Input, t.Status)
		} else {
			fmt.Printf("  id=%d input=%-4d status=%-10s result=%+v\n", t.ID, t.Input, t.Status, *t.Result)
		}
	}
}

// gatedProcessor makes the demo deterministic: every worker reports that it
// started a task and then waits until main opens the gate.
type gatedProcessor struct {
	inner   task.Processor
	started chan int
	gate    chan struct{}
}

func (g gatedProcessor) Validate(input int) error { return g.inner.Validate(input) }

func (g gatedProcessor) Process(input int) (task.Result, error) {
	g.started <- input
	<-g.gate
	return g.inner.Process(input)
}

func main() {
	const workers, capacity = 3, 2

	gp := gatedProcessor{
		inner:   task.NumberProcessor{},
		started: make(chan int, 16),
		gate:    make(chan struct{}),
	}
	svc := task.NewService(task.NewMemoryStorage(), gp)

	step("STEP 0. Start the worker pool",
		fmt.Sprintf("NewPool starts %d worker goroutines and a bounded queue (a buffered", workers),
		fmt.Sprintf("channel of task IDs) with room for %d waiting tasks.", capacity),
		"Workers sleep on the channel until a task ID arrives.")
	pool, err := task.NewPool(svc, workers, capacity)
	if err != nil {
		fmt.Println("cannot start pool:", err)
		return
	}
	_, err = task.NewPool(svc, 1, capacity)
	say("NewPool with 1 worker -> %v", err)
	say("errors.Is(err, ErrInvalidConfig) = %v", errors.Is(err, task.ErrInvalidConfig))
	pause()

	step("STEP 1. Create 6 tasks (nothing is processed yet)",
		"Create validates the input and stores the task as 'pending'.")
	inputs := []int{12, 97, 1_000_000, 1, 10_000_000, 415145, 360}
	var ids []int
	for _, n := range inputs {
		t, err := svc.Create(n)
		if err != nil {
			fmt.Printf("Create(%d) -> REJECTED: %v\n", n, err)
			continue
		}
		ids = append(ids, t.ID)
	}
	printStorage(svc)
	pause()

	step("STEP 2. Submit three tasks: all three workers start at the same time",
		"Submit marks the task 'queued' and puts its ID into the channel.",
		"It returns immediately, it does not wait for the result.",
		"Each idle worker takes one ID, moves the task to 'processing'",
		"and runs it. The processor is gated, so all three stay busy.")
	for _, id := range ids[:3] {
		if err := pool.Submit(id); err != nil {
			fmt.Println("Submit error:", err)
		}
	}
	for i := 0; i < 3; i++ {
		in := <-gp.started
		say("a worker started processing input %d", in)
	}
	say("3 tasks are being processed AT THE SAME TIME (nobody finished yet)")
	printStorage(svc)
	pause()

	step("STEP 3. Fill the queue",
		fmt.Sprintf("All workers are busy, so the next tasks wait in the queue (capacity %d).", capacity))
	for _, id := range ids[3:5] {
		if err := pool.Submit(id); err != nil {
			fmt.Println("Submit error:", err)
		}
	}
	printStorage(svc)
	pause()

	step("STEP 4. Submit when the queue is full",
		"Submit never blocks. It uses a non-blocking send: if the channel has",
		"no room it returns ErrQueueFull and puts the task back to 'pending'.")
	err = pool.Submit(ids[5])
	fmt.Printf("Submit(%d) -> error: %v\n", ids[5], err)
	say("errors.Is(err, ErrQueueFull) = %v", errors.Is(err, task.ErrQueueFull))
	printStorage(svc)
	say("the rejected task is 'pending' again, not stuck in 'queued'")
	pause()

	step("STEP 5. Invalid submissions",
		"A task that is not 'pending' cannot be submitted again,",
		"and an unknown ID is reported as not found.")
	err = pool.Submit(ids[0])
	fmt.Printf("Submit(%d) (processing) -> error: %v\n", ids[0], err)
	say("errors.Is(err, ErrInvalidState) = %v", errors.Is(err, task.ErrInvalidState))
	err = pool.Submit(999)
	fmt.Printf("Submit(999) -> error: %v\n", err)
	say("errors.Is(err, ErrNotFound) = %v", errors.Is(err, task.ErrNotFound))
	pause()

	step("STEP 6. Let the workers finish",
		"Opening the gate lets the 3 running tasks complete. The workers then",
		"take the 2 queued tasks from the channel. Workers are reused, one",
		"goroutine processes many tasks one after another.")
	close(gp.gate)
	for i := 0; i < 2; i++ {
		<-gp.started
	}
	say("the 2 queued tasks have left the queue, there is room again")
	if err := pool.Submit(ids[5]); err != nil {
		fmt.Println("Submit error:", err)
	} else {
		say("retry of Submit(%d) succeeded", ids[5])
	}
	pause()

	step("STEP 7. Shutdown",
		"Shutdown (1) sets 'stopped' and closes the queue channel under a lock,",
		"so Submit can never send on a closed channel; (2) workers keep reading",
		"until the channel is empty, so nothing accepted is lost;",
		"(3) WaitGroup.Wait returns when every worker goroutine has exited.")
	pool.Shutdown()
	say("Shutdown returned: all workers have stopped")
	printStorage(svc)
	pause()

	step("STEP 8. After shutdown",
		"New submissions are rejected, and calling Shutdown again is a no-op.")
	late, _ := svc.Create(50)
	err = pool.Submit(late.ID)
	fmt.Printf("Submit(%d) -> error: %v\n", late.ID, err)
	say("errors.Is(err, ErrPoolStopped) = %v", errors.Is(err, task.ErrPoolStopped))
	pool.Shutdown()
	say("second Shutdown: no panic, no error")
	printStorage(svc)
	fmt.Println()
	fmt.Println("Done.")
}
