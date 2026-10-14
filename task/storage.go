package task

import (
	"fmt"
	"sort"
)

type Storage interface {
	Add(t Task) (Task, error)
	Get(id int) (Task, error)
	Update(t Task) error
	List() []Task
}

type MemoryStorage struct {
	tasks  map[int]Task
	nextID int
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{tasks: make(map[int]Task), nextID: 1}
}

func (m *MemoryStorage) Add(t Task) (Task, error) {
	t.ID = m.nextID
	m.nextID++
	m.tasks[t.ID] = t.Clone()
	return t.Clone(), nil
}

func (m *MemoryStorage) Get(id int) (Task, error) {
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("task %d: %w", id, ErrNotFound)
	}
	return t.Clone(), nil
}

func (m *MemoryStorage) Update(t Task) error {
	if _, ok := m.tasks[t.ID]; !ok {
		return fmt.Errorf("task %d: %w", t.ID, ErrNotFound)
	}
	m.tasks[t.ID] = t.Clone()
	return nil
}

func (m *MemoryStorage) List() []Task {
	out := make([]Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, t.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
