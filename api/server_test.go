package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"sis/task"
)

const testTimeout = 5 * time.Second

// ---- test processors ----

// gate reports when a worker starts a task, then waits until the test opens it.
// It lets tests decide exactly what the workers are doing, without time.Sleep.
type gate struct {
	task.NumberProcessor
	started chan int
	release chan struct{}
	once    sync.Once
}

func newGate() *gate {
	return &gate{started: make(chan int, 64), release: make(chan struct{})}
}

func (g *gate) Process(ctx context.Context, in int) (task.Result, error) {
	g.started <- in
	<-g.release
	return g.NumberProcessor.Process(ctx, in)
}

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

// blocker never finishes by itself: it waits until its context is done.
type blocker struct {
	task.NumberProcessor
	started chan int
}

func newBlocker() blocker { return blocker{started: make(chan int, 64)} }

func (b blocker) Process(ctx context.Context, in int) (task.Result, error) {
	b.started <- in
	<-ctx.Done()
	return task.Result{}, ctx.Err()
}

type failing struct{ task.NumberProcessor }

func (failing) Process(context.Context, int) (task.Result, error) {
	return task.Result{}, errors.New("boom")
}

// ---- helpers ----

type env struct {
	svc  *task.Service
	pool *task.Pool
	srv  *Server
	h    http.Handler
}

func newEnv(t *testing.T, proc task.Processor, workers, capacity int, poolOpts []task.PoolOption, opts ...Option) *env {
	t.Helper()
	svc := task.NewService(task.NewMemoryStorage(), proc)
	pool, err := task.NewPool(svc, workers, capacity, poolOpts...)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		_ = pool.Shutdown(ctx)
	})
	if g, ok := proc.(*gate); ok {
		t.Cleanup(g.open) // runs before the pool cleanup above (last in, first out)
	}
	srv := NewServer("127.0.0.1:0", svc, pool, opts...)
	return &env{svc: svc, pool: pool, srv: srv, h: srv.Handler()}
}

func (e *env) shutdown(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := e.pool.Shutdown(ctx); err != nil {
		t.Fatalf("pool.Shutdown: %v", err)
	}
}

func do(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func post(h http.Handler, number int) *httptest.ResponseRecorder {
	return do(h, http.MethodPost, "/tasks", `{"number":`+strconv.Itoa(number)+`}`)
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("response is not valid JSON: %v\nbody: %q", err, rec.Body.String())
	}
	return v
}

func wantStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, want, rec.Body.String())
	}
}

func wantJSONError(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	e := decode[errorResponse](t, rec)
	if e.Error == "" {
		t.Error("error response has an empty message")
	}
	return e.Error
}

func recv(t *testing.T, ch <-chan int, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-ch:
		case <-time.After(testTimeout):
			t.Fatalf("timeout: received %d of %d signals", i, n)
		}
	}
}

func expectedResult(t *testing.T, input int) *resultResponse {
	t.Helper()
	r, err := task.NumberProcessor{}.Process(context.Background(), input)
	if err != nil {
		t.Fatalf("reference result for %d: %v", input, err)
	}
	return &resultResponse{IsPrime: r.IsPrime, Factors: r.Factors, DigitSum: r.DigitSum, Binary: r.Binary}
}

func assertCompletedOverHTTP(t *testing.T, h http.Handler, id, input int) {
	t.Helper()
	rec := do(h, http.MethodGet, "/tasks/"+strconv.Itoa(id), "")
	wantStatus(t, rec, http.StatusOK)
	got := decode[taskResponse](t, rec)
	if got.ID != id || got.Status != task.StatusCompleted || got.Input != input {
		t.Errorf("task %d: got %+v", id, got)
	}
	if !reflect.DeepEqual(got.Result, expectedResult(t, input)) {
		t.Errorf("task %d (input %d): result = %+v, want %+v", id, input, got.Result, expectedResult(t, input))
	}
}

// fillQueue brings a (2 workers, queue of 2) pool with a gate into this state:
// two tasks running, two tasks waiting in the queue, so the next one does not fit.
func fillQueue(t *testing.T, e *env, g *gate) {
	t.Helper()
	for i := 0; i < 2; i++ { // one at a time: wait until a worker has taken it
		wantStatus(t, post(e.h, 100+i), http.StatusAccepted)
		recv(t, g.started, 1)
	}
	for i := 2; i < 4; i++ {
		wantStatus(t, post(e.h, 100+i), http.StatusAccepted)
	}
}

// ---- POST /tasks ----

func TestCreate_Accepted(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 8, nil)

	rec := post(e.h, 12)
	wantStatus(t, rec, http.StatusAccepted)
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/1" {
		t.Errorf("Location = %q, want /tasks/1", loc)
	}
	got := decode[taskResponse](t, rec)
	if got.ID != 1 || got.Input != 12 {
		t.Errorf("got %+v, want id=1 input=12", got)
	}
	switch got.Status { // a worker may already have picked it up
	case task.StatusQueued, task.StatusProcessing, task.StatusCompleted:
	default:
		t.Errorf("Status = %q, want queued, processing or completed", got.Status)
	}

	e.shutdown(t)
	assertCompletedOverHTTP(t, e.h, 1, 12)
}

// The 202 must come back while the task is still being processed: the handler
// only submits to the pool and never processes the task itself.
func TestCreate_IsAsynchronous(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 8, nil)

	rec := post(e.h, 12) // would hang forever if the handler processed the task
	wantStatus(t, rec, http.StatusAccepted)
	recv(t, g.started, 1) // a worker is now inside Process, blocked on the gate

	rec = do(e.h, http.MethodGet, "/tasks/1", "")
	wantStatus(t, rec, http.StatusOK)
	got := decode[taskResponse](t, rec)
	if got.Status != task.StatusProcessing || got.Result != nil {
		t.Fatalf("while worker is busy: %+v, want processing without result", got)
	}
	if strings.Contains(rec.Body.String(), `"result"`) {
		t.Errorf("unfinished task must not have a result field: %s", rec.Body.String())
	}

	g.open()
	e.shutdown(t)
	assertCompletedOverHTTP(t, e.h, 1, 12)
}

func TestCreate_InvalidInput(t *testing.T) {
	tests := []struct{ name, body string }{
		{"zero", `{"number":0}`},
		{"one", `{"number":1}`},
		{"negative", `{"number":-5}`},
		{"above the maximum", `{"number":1000000001}`},
		{"field missing", `{}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
			rec := do(e.h, http.MethodPost, "/tasks", tt.body)
			wantStatus(t, rec, http.StatusUnprocessableEntity)
			wantJSONError(t, rec)
			if n := len(e.svc.List()); n != 0 {
				t.Errorf("invalid input was stored: %d tasks", n)
			}
		})
	}
}

func TestCreate_MalformedRequests(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"empty body", ``, http.StatusBadRequest},
		{"unclosed object", `{`, http.StatusBadRequest},
		{"not json", `not json`, http.StatusBadRequest},
		{"number as string", `{"number":"12"}`, http.StatusBadRequest},
		{"fractional number", `{"number":1.5}`, http.StatusBadRequest},
		{"array instead of object", `[12]`, http.StatusBadRequest},
		{"unknown field", `{"number":12,"extra":1}`, http.StatusBadRequest},
		{"two objects", `{"number":12}{"number":13}`, http.StatusBadRequest},
		{"garbage after object", `{"number":12} xyz`, http.StatusBadRequest},
		{"body too large", strings.Repeat(" ", maxBodyBytes+10) + `{"number":12}`, http.StatusRequestEntityTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
			rec := do(e.h, http.MethodPost, "/tasks", tt.body)
			wantStatus(t, rec, tt.wantStatus)
			wantJSONError(t, rec)
			if n := len(e.svc.List()); n != 0 {
				t.Errorf("rejected request created %d tasks", n)
			}
		})
	}
}

func TestCreate_WrongTypeMessageNamesTheField(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
	rec := do(e.h, http.MethodPost, "/tasks", `{"number":"12"}`)
	wantStatus(t, rec, http.StatusBadRequest)
	if msg := wantJSONError(t, rec); !strings.Contains(msg, "number") {
		t.Errorf("message %q should mention the field name", msg)
	}
}

// ---- GET /tasks/{id} ----

func TestGet_Existing(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 8, nil)
	inputs := []int{12, 97, 1_000_000}
	for _, in := range inputs {
		wantStatus(t, post(e.h, in), http.StatusAccepted)
	}
	e.shutdown(t)
	for i, in := range inputs {
		assertCompletedOverHTTP(t, e.h, i+1, in)
	}

	// Spot-check the exact JSON field names for 12.
	rec := do(e.h, http.MethodGet, "/tasks/1", "")
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"id": float64(1), "status": "completed", "input": float64(12),
		"result": map[string]any{
			"is_prime": false, "factors": []any{2.0, 2.0, 3.0}, "digit_sum": 3.0, "binary": "1100",
		},
	}
	if !reflect.DeepEqual(raw, want) {
		t.Errorf("JSON = %v\nwant   %v", raw, want)
	}
}

func TestGet_NotFound(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
	rec := do(e.h, http.MethodGet, "/tasks/999", "")
	wantStatus(t, rec, http.StatusNotFound)
	wantJSONError(t, rec)
}

func TestGet_InvalidID(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
	for _, id := range []string{"abc", "0", "-3", "1.5", "99999999999999999999"} {
		t.Run(id, func(t *testing.T) {
			rec := do(e.h, http.MethodGet, "/tasks/"+id, "")
			wantStatus(t, rec, http.StatusBadRequest)
			wantJSONError(t, rec)
		})
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
	tests := []struct{ method, path, wantAllow string }{
		{http.MethodGet, "/tasks", "POST"},
		{http.MethodPut, "/tasks", "POST"},
		{http.MethodDelete, "/tasks/1", "GET"},
		{http.MethodPost, "/tasks/1", "GET"},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			rec := do(e.h, tt.method, tt.path, "")
			wantStatus(t, rec, http.StatusMethodNotAllowed)
			if allow := rec.Header().Get("Allow"); !strings.Contains(allow, tt.wantAllow) {
				t.Errorf("Allow = %q, want it to contain %s", allow, tt.wantAllow)
			}
		})
	}
}

func TestUnknownPath(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
	wantStatus(t, do(e.h, http.MethodGet, "/nope", ""), http.StatusNotFound)
}

// ---- failures and timeouts reported through the API ----

func TestGet_FailedTask(t *testing.T) {
	e := newEnv(t, failing{}, 2, 4, nil)
	wantStatus(t, post(e.h, 12), http.StatusAccepted)
	e.shutdown(t)

	rec := do(e.h, http.MethodGet, "/tasks/1", "")
	wantStatus(t, rec, http.StatusOK)
	got := decode[taskResponse](t, rec)
	if got.Status != task.StatusFailed || got.Error != "boom" || got.Result != nil {
		t.Errorf("got %+v, want failed with error \"boom\" and no result", got)
	}
}

func TestGet_TimedOutTask(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, b, 2, 4, []task.PoolOption{task.WithTaskTimeout(20 * time.Millisecond)})
	wantStatus(t, post(e.h, 12), http.StatusAccepted)
	e.shutdown(t) // returns once the task has hit its deadline

	got := decode[taskResponse](t, do(e.h, http.MethodGet, "/tasks/1", ""))
	if got.Status != task.StatusFailed || got.Error != "task timed out" || got.Result != nil {
		t.Errorf("got %+v, want failed with \"task timed out\" and no result", got)
	}
}

// ---- concurrency ----

func TestConcurrentRequests(t *testing.T) {
	const clients = 50
	e := newEnv(t, task.NumberProcessor{}, 4, 64, nil)
	ts := httptest.NewServer(e.h)
	defer ts.Close()

	type outcome struct {
		id, input, status int
		err               error
	}
	results := make(chan outcome, clients)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(input int) {
			defer wg.Done()
			<-start
			body := `{"number":` + strconv.Itoa(input) + `}`
			resp, err := http.Post(ts.URL+"/tasks", "application/json", strings.NewReader(body))
			if err != nil {
				results <- outcome{err: err}
				return
			}
			defer resp.Body.Close()
			var tr taskResponse
			err = json.NewDecoder(resp.Body).Decode(&tr)
			results <- outcome{id: tr.ID, input: input, status: resp.StatusCode, err: err}
		}(1000 + i)
	}
	close(start)
	wg.Wait()
	close(results)

	seen := make(map[int]int) // id -> input
	for r := range results {
		if r.err != nil {
			t.Errorf("request failed: %v", r.err)
			continue
		}
		if r.status != http.StatusAccepted {
			t.Errorf("status = %d, want 202", r.status)
		}
		if prev, dup := seen[r.id]; dup {
			t.Errorf("id %d given to inputs %d and %d", r.id, prev, r.input)
		}
		seen[r.id] = r.input
	}
	if len(seen) != clients {
		t.Fatalf("got %d distinct ids, want %d", len(seen), clients)
	}

	e.shutdown(t)
	for id, input := range seen { // no task got another task's data or result
		assertCompletedOverHTTP(t, e.h, id, input)
	}
}

// ---- full queue ----

func TestCreate_QueueFull(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 2, nil)
	fillQueue(t, e, g)

	rec := post(e.h, 200)
	wantStatus(t, rec, http.StatusServiceUnavailable)
	if ra := rec.Header().Get("Retry-After"); ra != "1" {
		t.Errorf("Retry-After = %q, want 1", ra)
	}
	wantJSONError(t, rec)

	// The rejected task is not left behind.
	if n := len(e.svc.List()); n != 4 {
		t.Errorf("stored tasks = %d, want 4 (the rejected one must be removed)", n)
	}
	wantStatus(t, do(e.h, http.MethodGet, "/tasks/5", ""), http.StatusNotFound)

	// Once workers take tasks from the queue there is room again.
	g.open()
	recv(t, g.started, 2)
	wantStatus(t, post(e.h, 201), http.StatusAccepted)

	e.shutdown(t)
	for i := 0; i < 4; i++ {
		assertCompletedOverHTTP(t, e.h, i+1, 100+i)
	}
}

func TestCreate_QueueFull_WaitTimesOut(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 2, nil, WithSubmitWait(20*time.Millisecond))
	fillQueue(t, e, g)

	rec := post(e.h, 200)
	wantStatus(t, rec, http.StatusServiceUnavailable)
	wantJSONError(t, rec)
	if n := len(e.svc.List()); n != 4 {
		t.Errorf("stored tasks = %d, want 4", n)
	}
}

func TestCreate_QueueFull_AcceptedWhenRoomAppears(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 2, nil, WithSubmitWait(testTimeout))
	fillQueue(t, e, g)

	codes := make(chan int, 1)
	go func() { codes <- post(e.h, 200).Code }()
	g.open() // workers drain the queue, room appears
	select {
	case code := <-codes:
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", code)
		}
	case <-time.After(testTimeout):
		t.Fatal("request did not return")
	}
	e.shutdown(t)
	if n := len(e.svc.List()); n != 5 {
		t.Errorf("stored tasks = %d, want 5", n)
	}
}

// ---- contexts ----

// If the client goes away while its request waits for queue room, the wait
// ends and the half-created task is removed.
func TestCreate_RequestCanceledWhileWaiting(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 2, nil, WithSubmitWait(testTimeout))
	fillQueue(t, e, g)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"number":200}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)

	wantStatus(t, rec, http.StatusServiceUnavailable)
	if n := len(e.svc.List()); n != 4 {
		t.Errorf("stored tasks = %d, want 4", n)
	}
}

// The request context only limits the wait for queue room. Once the task is
// accepted, canceling the request (client disconnects) must not cancel it.
func TestRequestCancelDoesNotCancelAcceptedTask(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 4, nil, WithSubmitWait(testTimeout))

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"number":360}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	wantStatus(t, rec, http.StatusAccepted)
	recv(t, g.started, 1)

	cancel() // the client is gone while the task is being processed
	g.open()
	e.shutdown(t)
	assertCompletedOverHTTP(t, e.h, 1, 360)
}

// ---- shutdown ----

func TestShutdown_RejectsNewTasks(t *testing.T) {
	e := newEnv(t, task.NumberProcessor{}, 2, 4, nil)
	wantStatus(t, post(e.h, 12), http.StatusAccepted)

	e.pool.StopAccepting() // shutdown begins

	rec := post(e.h, 97)
	wantStatus(t, rec, http.StatusServiceUnavailable)
	if msg := wantJSONError(t, rec); !strings.Contains(msg, "shutting down") {
		t.Errorf("message = %q, want it to mention shutting down", msg)
	}
	if n := len(e.svc.List()); n != 1 {
		t.Errorf("stored tasks = %d, want 1 (rejected task must not remain)", n)
	}

	// Reading still works, and the task accepted before shutdown finishes.
	e.shutdown(t)
	assertCompletedOverHTTP(t, e.h, 1, 12)
}

// A request that is waiting for room in a full queue must be answered at once
// when shutdown begins, instead of delaying the shutdown.
func TestShutdown_WakesRequestWaitingForQueueRoom(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 2, nil, WithSubmitWait(testTimeout))
	fillQueue(t, e, g)

	recCh := make(chan *httptest.ResponseRecorder, 1)
	go func() { recCh <- post(e.h, 200) }()
	// The new task (id 5) is marked queued just before the handler starts waiting.
	deadline := time.Now().Add(testTimeout)
	for {
		if got, err := e.svc.Get(5); err == nil && got.Status == task.StatusQueued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("request never started waiting for queue room")
		}
		runtime.Gosched()
	}

	e.pool.StopAccepting()
	select {
	case rec := <-recCh:
		wantStatus(t, rec, http.StatusServiceUnavailable)
		if msg := wantJSONError(t, rec); !strings.Contains(msg, "shutting down") {
			t.Errorf("message = %q, want it to mention shutting down", msg)
		}
	case <-time.After(testTimeout):
		t.Fatal("waiting request was not answered when shutdown began")
	}
	if n := len(e.svc.List()); n != 4 {
		t.Errorf("stored tasks = %d, want 4", n)
	}
}

func startServer(t *testing.T, e *env) (baseURL string, serveErr <-chan error) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ch := make(chan error, 1)
	go func() { ch <- e.srv.Serve(l) }()
	return "http://" + l.Addr().String(), ch
}

func httpPost(baseURL string, number int) (int, error) {
	client := &http.Client{Timeout: testTimeout, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Post(baseURL+"/tasks", "application/json", bytes.NewReader([]byte(`{"number":`+strconv.Itoa(number)+`}`)))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

func TestServer_GracefulShutdown(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 4, nil)
	base, serveErr := startServer(t, e)

	for i := 0; i < 2; i++ {
		code, err := httpPost(base, 100+i)
		if err != nil || code != http.StatusAccepted {
			t.Fatalf("POST: status %d, err %v", code, err)
		}
	}
	recv(t, g.started, 2) // both tasks are running

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		shutdownDone <- e.srv.Shutdown(ctx)
	}()

	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned (%v) while accepted tasks were still running", err)
	default:
	}

	g.open() // let the accepted tasks finish
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Shutdown did not return after tasks finished")
	}

	select {
	case <-e.pool.Done():
	default:
		t.Error("Shutdown returned but workers have not exited")
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		t.Errorf("Serve returned %v, want http.ErrServerClosed", err)
	}
	if _, err := httpPost(base, 12); err == nil {
		t.Error("server still accepts connections after Shutdown")
	}
	assertCompletedOverHTTP(t, e.h, 1, 100)
	assertCompletedOverHTTP(t, e.h, 2, 101)
}

func TestServer_ShutdownDeadline(t *testing.T) {
	b := newBlocker()
	e := newEnv(t, b, 2, 4, nil)
	base, serveErr := startServer(t, e)

	for i := 0; i < 3; i++ { // 2 running, 1 queued
		if code, err := httpPost(base, 100+i); err != nil || code != http.StatusAccepted {
			t.Fatalf("POST: status %d, err %v", code, err)
		}
	}
	recv(t, b.started, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := e.srv.Shutdown(ctx)
	if !errors.Is(err, task.ErrShutdownTimeout) {
		t.Fatalf("Shutdown error = %v, want ErrShutdownTimeout", err)
	}

	select {
	case <-e.pool.Done():
	case <-time.After(testTimeout):
		t.Fatal("workers did not exit after the shutdown deadline")
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		t.Errorf("Serve returned %v, want http.ErrServerClosed", err)
	}
	for id := 1; id <= 3; id++ { // canceled, not completed, not stuck
		got, err := e.svc.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != task.StatusFailed || got.Error != "task canceled" || got.Result != nil {
			t.Errorf("task %d: %+v, want failed with \"task canceled\"", id, got)
		}
	}
}
