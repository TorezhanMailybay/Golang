// Package api is the HTTP layer of the SIS application.
//
// Handlers never process tasks themselves: they validate the request, create
// the task and hand its ID to the worker pool, then answer 202 at once.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"sis/task"
)

const (
	maxBodyBytes      = 1 << 20 // 1 MiB
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 30 * time.Second // must be longer than the submit wait
	idleTimeout       = 60 * time.Second
)

// Server wires the HTTP endpoints to a task.Service and a task.Pool.
type Server struct {
	svc        *task.Service
	pool       *task.Pool
	http       *http.Server
	submitWait time.Duration
	logger     *slog.Logger
}

// Option configures a Server.
type Option func(*Server)

// WithSubmitWait sets how long POST /tasks may wait for room in a full queue
// before answering 503. Zero (the default) rejects immediately.
func WithSubmitWait(d time.Duration) Option {
	return func(s *Server) { s.submitWait = d }
}

// WithLogger sets the logger for unexpected errors (default: discard).
func WithLogger(l *slog.Logger) Option {
	return func(s *Server) { s.logger = l }
}

// NewServer builds the server. It does not start listening.
func NewServer(addr string, svc *task.Service, pool *task.Pool, opts ...Option) *Server {
	s := &Server{
		svc:    svc,
		pool:   pool,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, opt := range opts {
		opt(s)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", s.handleCreate)
	mux.HandleFunc("GET /tasks/{id}", s.handleGet)

	s.http = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
	return s
}

// Handler returns the routes, for tests with httptest.
func (s *Server) Handler() http.Handler { return s.http.Handler }

// ListenAndServe blocks until the server stops. After Shutdown it returns http.ErrServerClosed.
func (s *Server) ListenAndServe() error { return s.http.ListenAndServe() }

// Serve is like ListenAndServe on an existing listener.
func (s *Server) Serve(l net.Listener) error { return s.http.Serve(l) }

// Shutdown stops the application gracefully, all steps sharing one deadline (ctx):
//  1. the pool stops accepting tasks (new POST /tasks get 503);
//  2. the HTTP server stops listening and waits for requests in progress;
//  3. the pool lets the already accepted tasks finish and waits for the workers.
//
// If ctx expires, remaining connections are closed, running tasks are canceled,
// and the returned error says so (it matches ErrShutdownTimeout / ctx.Err()).
func (s *Server) Shutdown(ctx context.Context) error {
	s.pool.StopAccepting()
	httpErr := s.http.Shutdown(ctx)
	if httpErr != nil {
		_ = s.http.Close()
	}
	poolErr := s.pool.Shutdown(ctx)
	return errors.Join(httpErr, poolErr)
}

// ---- JSON types ----

type createRequest struct {
	Number int `json:"number"`
}

type resultResponse struct {
	IsPrime  bool   `json:"is_prime"`
	Factors  []int  `json:"factors"`
	DigitSum int    `json:"digit_sum"`
	Binary   string `json:"binary"`
}

type taskResponse struct {
	ID     int             `json:"id"`
	Status task.Status     `json:"status"`
	Input  int             `json:"input"`
	Result *resultResponse `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func toResponse(t task.Task) taskResponse {
	resp := taskResponse{ID: t.ID, Status: t.Status, Input: t.Input, Error: t.Error}
	if t.Result != nil {
		resp.Result = &resultResponse{
			IsPrime:  t.Result.IsPrime,
			Factors:  t.Result.Factors,
			DigitSum: t.Result.DigitSum,
			Binary:   t.Result.Binary,
		}
	}
	return resp
}

// ---- handlers ----

// handleCreate: POST /tasks
func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeDecodeError(w, err)
		return
	}

	t, err := s.svc.Create(req.Number)
	if err != nil {
		s.writeError(w, err)
		return
	}

	if err := s.submit(r.Context(), t.ID); err != nil {
		// The task was never accepted: remove it so a rejected request
		// leaves nothing behind.
		if derr := s.svc.Discard(t.ID); derr != nil {
			s.logger.Error("cannot discard rejected task", "id", t.ID, "error", derr)
		}
		s.writeError(w, err)
		return
	}

	// Report the state as it is right now: a worker may already have started.
	current, err := s.svc.Get(t.ID)
	if err != nil {
		s.writeError(w, err)
		return
	}
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(t.ID))
	writeJSON(w, http.StatusAccepted, toResponse(current))
}

// submit hands the task to the pool. The request context is used ONLY to
// limit the wait for room in a full queue. Once the pool accepts the task,
// it runs with a context owned by the pool, so a client that disconnects
// cannot cancel it.
func (s *Server) submit(ctx context.Context, id int) error {
	if s.submitWait <= 0 {
		return s.pool.Submit(id)
	}
	ctx, cancel := context.WithTimeout(ctx, s.submitWait)
	defer cancel()
	return s.pool.SubmitWait(ctx, id)
}

// handleGet: GET /tasks/{id}
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "task id must be a positive integer"})
		return
	}
	t, err := s.svc.Get(id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t))
}

// ---- helpers ----

// decodeJSON reads exactly one JSON object: unknown fields, trailing data and
// bodies over maxBodyBytes are errors.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain a single JSON object")
		}
		return err
	}
	return nil
}

func (s *Server) writeDecodeError(w http.ResponseWriter, err error) {
	var (
		tooBig    *http.MaxBytesError
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
	)
	switch {
	case errors.As(err, &tooBig):
		writeJSON(w, http.StatusRequestEntityTooLarge,
			errorResponse{Error: fmt.Sprintf("request body must not exceed %d bytes", maxBodyBytes)})
	case errors.Is(err, io.EOF):
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "request body must not be empty"})
	case errors.As(err, &syntaxErr), errors.Is(err, io.ErrUnexpectedEOF):
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "malformed JSON"})
	case errors.As(err, &typeErr):
		writeJSON(w, http.StatusBadRequest,
			errorResponse{Error: fmt.Sprintf("field %q has the wrong type: expected %s, got %s", typeErr.Field, typeErr.Type, typeErr.Value)})
	default: // unknown field, trailing data
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
	}
}

// writeError maps application errors to HTTP status codes.
func (s *Server) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, task.ErrInvalidInput):
		writeJSON(w, http.StatusUnprocessableEntity, errorResponse{Error: err.Error()})
	case errors.Is(err, task.ErrNotFound):
		writeJSON(w, http.StatusNotFound, errorResponse{Error: err.Error()})
	case errors.Is(err, task.ErrPoolStopped):
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "server is shutting down, task not accepted"})
	case errors.Is(err, task.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "task queue is full, try again later"})
	default:
		s.logger.Error("unexpected error", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
