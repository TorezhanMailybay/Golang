# SIS - Number Analyzer (Checkpoint 2: concurrent processing)

An in-memory Go application. A **task** is a unit of work: an integer is
validated, analyzed, and the result is stored in the task. Checkpoint 2 adds a
**worker pool** that processes tasks concurrently through a bounded queue.
All Checkpoint 1 functionality (`Create`, `Get`, `List`, synchronous `Process`) still works.

## Domain

- **Input:** an integer `n`, valid range `[2, 1_000_000_000]`.
- **Processing:** primality, prime factors, digit sum, binary representation.
- **Result:** `Result{IsPrime, Factors, DigitSum, Binary}`.

Example: `12` -> `IsPrime=false, Factors=[2 2 3], DigitSum=3, Binary="1100"`.

## How tasks are created and submitted

```go
svc := task.NewService(task.NewMemoryStorage(), task.NumberProcessor{})
pool, err := task.NewPool(svc, 4, 16) // 4 workers, queue capacity 16

t, _ := svc.Create(12)       // validate + store, status pending
err = pool.Submit(t.ID)      // queue it and return immediately
// ... later
got, _ := svc.Get(t.ID)      // safe at any time, even while workers run
pool.Shutdown()              // stop accepting, finish accepted tasks, wait for workers
```

`pool.SubmitInput(n)` does `Create` + `Submit` in one call.

## Concurrency design

```
 Submit --> [ bounded queue: chan int (task IDs) ] --> Worker 1 --\
 Submit -->                                         --> Worker 2 ---> Service --> MemoryStorage (RWMutex)
 Submit -->                                         --> Worker N --/
```

- **Workers:** fixed number chosen in `NewPool(svc, workers, capacity)`, at least 2
  (the demo and tests use 2-4). Workers are reused: each loops over the queue
  until it is closed and empty. There is no goroutine per task.
- **Queue:** a buffered `chan int` of task IDs. Capacity is the `capacity` argument
  (the demo uses 2). It never grows.
- **Full queue:** `Submit` does a non-blocking send. If there is no room it returns
  `ErrQueueFull` and the task goes back to `pending`, so the caller may retry.
  `Submit` never blocks, so a caller cannot hang because the pool stopped.
- **Order:** not guaranteed. Tasks may finish in any order; results are stored per task ID.

## Task lifecycle

```
pending --> queued --> processing --> completed
   ^           |            |
   +-----------+            +-------> failed
 (queue full)
```

| From         | Allowed next                    |
|--------------|---------------------------------|
| `pending`    | `queued`, `processing` (sync `Service.Process`) |
| `queued`     | `processing`, `pending` (rollback when the queue is full) |
| `processing` | `completed`, `failed`           |
| `completed`  | none                            |
| `failed`     | none (no retries)               |

Submitting a task that is not `pending` returns `ErrInvalidState`.
If processing returns an error the task becomes `failed` with `Error` set and no result.

## Synchronization

- `MemoryStorage` guards the map **and** the tasks in it with one `sync.RWMutex`
  (`Get`/`List` use the read lock, `Add`/`Update`/`Modify` the write lock).
  Tasks are stored and returned as deep copies, so nobody holds a pointer into shared data.
- `Storage.Modify` is an atomic read-modify-write. Every status change goes through it,
  so "check that the move is allowed" and "write the new status" cannot be separated.
  That is what prevents two workers (or two `Submit` calls) from taking the same task:
  of many concurrent claims exactly one succeeds, the others get `ErrInvalidState`.
- Processing runs **without any lock**: a worker claims the task (`queued -> processing`),
  computes the result, then stores it with `processing -> completed` in one `Modify`.
- `Pool` has its own `sync.RWMutex` + `stopped` flag only for `Submit` vs `Shutdown`.
  `Service` has only immutable fields, so it needs no lock. Lock order is always
  pool lock then storage lock, and workers never take the pool lock: no deadlock.

## Shutdown

`Pool.Shutdown()`:
1. takes the write lock, sets `stopped`, closes the queue (the only place it is closed);
2. releases the lock; later `Submit` calls return `ErrPoolStopped`;
3. workers drain the remaining queued IDs, then their `range` loop ends;
4. `WaitGroup.Wait()` returns when all workers have exited.

Because `Submit` sends while holding the read lock, a send on a closed channel is impossible.
Calling `Shutdown` again is a safe no-op (it just waits on the already finished `WaitGroup`).
Accepted tasks are never discarded. Context cancellation is not part of this checkpoint.

## Errors

`ErrInvalidInput`, `ErrNotFound`, `ErrInvalidState`, `ErrQueueFull`, `ErrPoolStopped`,
`ErrInvalidConfig`. Check them with `errors.Is`.

## Run and check

```bash
go run .
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```
