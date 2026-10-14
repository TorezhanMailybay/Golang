package main

import (
	"fmt"
	"log"

	"sis/task"
)

func main() {
	svc := task.NewService(task.NewMemoryStorage(), task.NumberProcessor{})

	for _, n := range []int{12, 97, 1_000_000} {
		t, err := svc.Create(n)
		if err != nil {
			log.Fatal(err)
		}
		done, err := svc.Process(t.ID)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("task %d: input=%d status=%s result=%+v\n", done.ID, done.Input, done.Status, *done.Result)
	}

	if _, err := svc.Create(1); err != nil {
		fmt.Println("expected error:", err)
	}
}
