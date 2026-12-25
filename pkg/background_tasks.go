package lookupx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Asynchronous reload/index task manager, for reloads large enough that an
// HTTP request must return immediately while progress stays observable and
// cancellable through a task ID.

type TaskStatus string

const (
	TaskQueued    TaskStatus = "queued"
	TaskRunning   TaskStatus = "running"
	TaskSucceeded TaskStatus = "succeeded"
	TaskFailed    TaskStatus = "failed"
	TaskCancelled TaskStatus = "cancelled"
)

type TaskInfo struct {
	ID         string       `json:"id"`
	IndexID    string       `json:"index_id"`
	Status     TaskStatus   `json:"status"`
	StartedAt  time.Time    `json:"started_at,omitempty"`
	FinishedAt time.Time    `json:"finished_at,omitempty"`
	Progress   BulkProgress `json:"progress"`
	Stats      BulkStats    `json:"stats"`
	Error      string       `json:"error,omitempty"`
}
type TaskManager struct {
	mu      sync.RWMutex
	seq     uint64
	tasks   map[string]*TaskInfo
	cancels map[string]context.CancelFunc
	order   []string
	// MaxRetained bounds finished-task retention (default 256).
	MaxRetained int
}

func NewTaskManager() *TaskManager {
	return &TaskManager{tasks: map[string]*TaskInfo{}, cancels: map[string]context.CancelFunc{}}
}
func (tm *TaskManager) StartReload(parent context.Context, mgr *MultiIndexManager, indexID string) string {
	ctx, cancel := context.WithCancel(parent)
	id := fmt.Sprintf("task-%d", atomic.AddUint64(&tm.seq, 1))
	ti := &TaskInfo{ID: id, IndexID: indexID, Status: TaskQueued}
	tm.mu.Lock()
	tm.tasks[id] = ti
	tm.cancels[id] = cancel
	tm.order = append(tm.order, id)
	tm.evictLocked()
	tm.mu.Unlock()
	go func() {
		tm.update(id, func(t *TaskInfo) { t.Status = TaskRunning; t.StartedAt = time.Now() })
		stats, err := mgr.Reload(ctx, indexID)
		tm.mu.Lock()
		defer tm.mu.Unlock()
		delete(tm.cancels, id)
		t := tm.tasks[id]
		t.Stats = stats
		t.FinishedAt = time.Now()
		if err != nil {
			if ctx.Err() != nil {
				t.Status = TaskCancelled
			} else {
				t.Status = TaskFailed
				t.Error = err.Error()
			}
		} else {
			t.Status = TaskSucceeded
		}
		tm.evictLocked()
	}()
	return id
}
func (tm *TaskManager) update(id string, fn func(*TaskInfo)) {
	tm.mu.Lock()
	if t := tm.tasks[id]; t != nil {
		fn(t)
	}
	tm.mu.Unlock()
}
func (tm *TaskManager) Get(id string) (TaskInfo, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if t := tm.tasks[id]; t != nil {
		return *t, true
	}
	return TaskInfo{}, false
}
func (tm *TaskManager) List() []TaskInfo {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	out := make([]TaskInfo, 0, len(tm.tasks))
	for _, t := range tm.tasks {
		out = append(out, *t)
	}
	return out
}
func (tm *TaskManager) Cancel(id string) bool {
	tm.mu.Lock()
	c := tm.cancels[id]
	tm.mu.Unlock()
	if c != nil {
		c()
		return true
	}
	return false
}

var managerTasks sync.Map // map[*MultiIndexManager]*TaskManager
func (m *MultiIndexManager) Tasks() *TaskManager {
	if v, ok := managerTasks.Load(m); ok {
		return v.(*TaskManager)
	}
	tm := NewTaskManager()
	v, _ := managerTasks.LoadOrStore(m, tm)
	return v.(*TaskManager)
}

// evictLocked drops oldest finished tasks beyond MaxRetained.
func (tm *TaskManager) evictLocked() {
	maxRetained := tm.MaxRetained
	if maxRetained <= 0 {
		maxRetained = 256
	}
	for len(tm.tasks) > maxRetained && len(tm.order) > 0 {
		oldest := tm.order[0]
		t := tm.tasks[oldest]
		if t != nil && (t.Status == TaskRunning || t.Status == TaskQueued) {
			break
		}
		tm.order = tm.order[1:]
		delete(tm.tasks, oldest)
		delete(tm.cancels, oldest)
	}
}

// Close cancels all running tasks (graceful shutdown).
func (tm *TaskManager) Close() {
	tm.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(tm.cancels))
	for _, c := range tm.cancels {
		cancels = append(cancels, c)
	}
	tm.mu.Unlock()
	for _, c := range cancels {
		c()
	}
}
