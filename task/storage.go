package task

import (
	"fmt"
	"sort"
	"sync"
)

// Storage must be safe for concurrent use.
type Storage interface {
	Add(t Task) (Task, error)
	Get(id int) (Task, error)
	Update(t Task) error
	// Modify applies fn to the task atomically: nobody else can read or
	// write this storage between the read and the write. If fn returns
	// an error nothing is stored. fn must be fast and must not call the storage.
	Modify(id int, fn func(t *Task) error) (Task, error)
	// DeletePending removes a task that was never submitted (still pending).
	// It exists so the API can undo Create when the queue rejects the task.
	DeletePending(id int) error
	List() []Task
}

// MemoryStorage guards the map AND the tasks inside it with one RWMutex.
// Tasks are stored and returned as deep copies, so no caller ever holds
// a pointer into the shared data.
type MemoryStorage struct {
	mu     sync.RWMutex
	tasks  map[int]Task
	nextID int
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{tasks: make(map[int]Task), nextID: 1}
}

func (m *MemoryStorage) Add(t Task) (Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t.ID = m.nextID
	m.nextID++
	m.tasks[t.ID] = t.Clone()
	return t.Clone(), nil
}

func (m *MemoryStorage) Get(id int) (Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("task %d: %w", id, ErrNotFound)
	}
	return t.Clone(), nil
}

func (m *MemoryStorage) Update(t Task) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tasks[t.ID]; !ok {
		return fmt.Errorf("task %d: %w", t.ID, ErrNotFound)
	}
	m.tasks[t.ID] = t.Clone()
	return nil
}

func (m *MemoryStorage) Modify(id int, fn func(t *Task) error) (Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("task %d: %w", id, ErrNotFound)
	}
	work := stored.Clone()
	if err := fn(&work); err != nil {
		return Task{}, err
	}
	m.tasks[id] = work.Clone()
	return work.Clone(), nil
}

func (m *MemoryStorage) DeletePending(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return fmt.Errorf("task %d: %w", id, ErrNotFound)
	}
	if t.Status != StatusPending {
		return fmt.Errorf("task %d is %s, only pending tasks can be deleted: %w", id, t.Status, ErrInvalidState)
	}
	delete(m.tasks, id)
	return nil
}

func (m *MemoryStorage) List() []Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, t.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
