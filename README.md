# SIS - Number Analyzer (Checkpoint 3: HTTP API)

A Go application that analyzes integers. A **task** is one unit of work: a number is
validated, queued, processed by a worker, and the result is stored in the task.

- Checkpoint 1: domain model, validation, lifecycle, in-memory storage, tests.
- Checkpoint 2: worker pool, bounded queue, synchronization, shutdown.
- **Checkpoint 3:** HTTP API (`net/http`), context cancellation and timeouts, graceful shutdown.

## Domain

- **Input:** an integer `n` in `[2, 1_000_000_000]`.
- **Processing:** primality, prime factors, digit sum, binary form.
- **Result:** `12` -> not prime, factors `[2 2 3]`, digit sum `3`, binary `1100`.

## Build and run

Requires Go 1.27.

```bash
go build -o sis .
./sis                    # listens on :8080
# or without building:
go run .
```

Flags:

| Flag | Default | Meaning |
|------|---------|---------|
| `-addr` | `:8080` | address to listen on |
| `-workers` | `4` | worker goroutines (at least 2) |
| `-queue` | `16` | queue capacity (waiting tasks) |
| `-task-timeout` | `30s` | maximum processing time of one task, `0` = no limit |
| `-submit-wait` | `0` | how long `POST /tasks` waits for room in a full queue, `0` = answer 503 at once |
| `-shutdown-timeout` | `15s` | how long graceful shutdown may take |
| `-delay` | `0` | demo only: extra time every task takes |

Stop it with Ctrl+C (graceful shutdown, see below).

Demo with a visible queue and shutdown:

```bash
go run . -workers 2 -queue 2 -delay 5s
```

## HTTP API

All bodies are JSON. Errors always look like `{"error": "message"}`.

### `POST /tasks` - create a task

Request: `{"number": 12}`

```bash
curl -i -X POST http://localhost:8080/tasks -H "Content-Type: application/json" -d '{"number":12}'
```

PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/tasks -ContentType 'application/json' -Body '{"number":12}'
```

Response `202 Accepted` (returned without waiting for processing), header `Location: /tasks/1`:

```json
{"id": 1, "status": "queued", "input": 12}
```

`status` is the state at that moment: a worker may already have started, so it can also be `processing`.

| Status | When |
|--------|------|
| `202` | task accepted by the worker pool |
| `400` | malformed JSON, empty body, wrong field type, unknown field, more than one JSON value |
| `413` | body larger than 1 MiB |
| `422` | valid JSON but invalid input (number out of range or missing) |
| `503` | queue is full (header `Retry-After: 1`), or the server is shutting down |

A rejected request (400, 422, 503) leaves no task behind.

### `GET /tasks/{id}` - get a task

```bash
curl http://localhost:8080/tasks/1
```

```powershell
Invoke-RestMethod http://localhost:8080/tasks/1
```

`200 OK` while processing (no `result` yet):

```json
{"id": 1, "status": "processing", "input": 12}
```

`200 OK` when done:

```json
{
  "id": 1,
  "status": "completed",
  "input": 12,
  "result": {"is_prime": false, "factors": [2, 2, 3], "digit_sum": 3, "binary": "1100"}
}
```

A task that failed has `"status": "failed"` and an `error` (for example `"task timed out"`), no `result`.

| Status | When |
|--------|------|
| `200` | task found |
| `400` | id is not a positive integer |
| `404` | no task with this id |

Other methods on these paths return `405 Method Not Allowed` with an `Allow` header.

## How the HTTP API uses the worker pool

```
POST /tasks -> validate -> Create (pending) -> Submit (queued) -> 202
                                                   |
                                          bounded queue (chan int)
                                                   |
                         Worker 1..N: queued -> processing -> completed / failed
GET /tasks/{id} reads the current state from the storage at any time
```

- Handlers (`api/server.go`) never process tasks and never call `Service.Process`.
  They create the task and give its ID to the pool, then answer `202` immediately.
- The queue is bounded. When it is full, `POST` answers `503` + `Retry-After`; the task that
  was created for that request is removed (`Service.Discard`).
- With `-submit-wait` the handler may wait for room, but only as long as the request lives
  and not longer than the configured time.
- Many requests run at once (`net/http` serves each in its own goroutine). Safety comes from
  the storage lock and from atomic status changes (`Storage.Modify`), described in Checkpoint 2.

## Cancellation and timeouts

| What | How |
|------|-----|
| Per-task time limit | `WithTaskTimeout` / `-task-timeout`: each task runs with `context.WithTimeout`. Exceeded -> the processor stops, task is `failed` with `"task timed out"`. |
| Processor cancellation | `Processor.Process(ctx, input)` checks `ctx` (the prime-factor loop checks it regularly). |
| Waiting for queue room | `Pool.SubmitWait(ctx, id)` / `-submit-wait`: the wait ends on timeout, on client cancellation, or when shutdown begins. The task goes back to `pending` and the handler removes it. |
| Shutdown deadline | `Pool.Shutdown(ctx)`: if the deadline passes, running tasks are canceled through their context. |

Rules that keep this correct:

- **The HTTP request context never controls a task.** The request context only limits the wait
  for queue room. Every task runs with a context owned by the pool (derived from the pool's
  own base context), so a client that disconnects after the `202` cannot cancel its task.
- **Canceled or timed-out tasks are never `completed`.** If the context is done, the task becomes
  `failed` (`"task timed out"` or `"task canceled"`) even if the processor returned a value; the
  late result is discarded.
- **No stuck states.** After a forced shutdown every accepted task is `completed` or `failed`;
  none stays `queued` or `processing`. Tasks that were still waiting in the queue are taken by
  workers and fail at once as `"task canceled"`.
- **No goroutine leaks.** Workers exit when the queue is closed and empty; the pool's base
  context is canceled when the last worker exits; `Pool.Done()` is closed at that moment.

## Task lifecycle

```
pending --> queued --> processing --> completed
   ^           |            |
   +-----------+            +-------> failed
 (queue full / not accepted)
```

| From | Allowed next |
|------|--------------|
| `pending` | `queued`, `processing` (synchronous `Service.Process`) |
| `queued` | `processing`, `pending` (rollback when the queue does not accept the task) |
| `processing` | `completed`, `failed` |
| `completed`, `failed` | none |

## Graceful shutdown

Started by Ctrl+C or SIGTERM. All steps share one deadline (`-shutdown-timeout`):

1. **Stop accepting tasks:** `Pool.StopAccepting()`. New `POST /tasks` get `503 "server is shutting down"`;
   requests waiting for queue room are woken up and answered `503`.
2. **Stop the HTTP server:** `http.Server.Shutdown` closes the listener and waits for requests in progress.
3. **Finish accepted tasks:** the pool closes its queue; workers process everything already accepted.
4. **Terminate workers:** each worker leaves its loop when the queue is closed and empty;
   `WaitGroup` + `Pool.Done()` confirm that all workers exited.
5. **Deadline:** if time runs out, remaining connections are closed, running tasks are canceled,
   and the program logs the timeout and exits with an error. Finishing all accepted tasks
   is not guaranteed in that case.

Why there are no races, deadlocks or channel panics:

- The queue is closed in exactly one place (`StopAccepting`, once, under the pool's write lock),
  and `Submit` sends while holding the read lock, so a send on a closed channel cannot happen.
- A `Submit` that waits for room is woken through a separate `stopping` channel that is closed
  before the write lock is requested, so a waiting submitter can never block the shutdown.
- `Shutdown` can be called many times and from many goroutines.

## Project layout

```
main.go              flags, wiring, signal handling, shutdown sequence
api/server.go        HTTP handlers, JSON errors, Server.Shutdown
api/server_test.go   HTTP tests (httptest, real listener for shutdown)
task/task.go         Task, statuses, allowed transitions
task/processor.go    Processor interface, NumberProcessor
task/storage.go      Storage interface, MemoryStorage (RWMutex, atomic Modify)
task/service.go      Create / Get / Process / Discard, status handling
task/pool.go         worker pool, bounded queue, SubmitWait, Shutdown
task/*_test.go       tests of Checkpoints 1-3 for the task package
```

## Tests

```bash
go test ./...          # all tests
go test -race ./...    # with the race detector
go test -v ./api       # list every HTTP test
```

Before submitting:

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

Concurrent tests are synchronized with channels and task states, not with `time.Sleep`.
