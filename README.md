# SIS - Number Analyzer (Checkpoint 1)

A synchronous, in-memory Go application. A **task** is a unit of work:
an integer is validated, analyzed, and the result is stored in the task.

## Domain

- **Input:** an integer `n`, valid range `[2, 1_000_000_000]`
  (the upper bound keeps trial-division factorization fast).
- **Processing:** primality, prime factors, digit sum, binary representation.
- **Result:** `Result{IsPrime, Factors, DigitSum, Binary}`.

Example: `12` -> `IsPrime=false, Factors=[2 2 3], DigitSum=3, Binary="1100"`.

## Task lifecycle

```
pending --> processing --> completed
```

| From         | Allowed next |
|--------------|--------------|
| `pending`    | `processing` |
| `processing` | `completed`  |
| `completed`  | none         |

Any other transition (for example processing a completed task again)
returns `ErrInvalidState`.

## Errors

- `ErrInvalidInput` - input fails validation
- `ErrNotFound` - no task with such ID
- `ErrInvalidState` - transition not allowed by the lifecycle

Check them with `errors.Is`.

## Design

- `task.Task`, `Status`, `Result` - domain model; the transition table is in one place.
- `task.Processor` (interface) - validation and processing logic; `NumberProcessor` is the default.
- `task.Storage` (interface) - `MemoryStorage` keeps tasks in a `map[int]Task`; stores and returns deep copies.
- `task.Service` - `Create`, `Get`, `List`, `Process`; depends only on the interfaces.

## Run and check

```bash
go run .
gofmt -l .
go vet ./...
go test ./...
```
