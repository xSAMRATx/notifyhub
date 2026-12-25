package store

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/model"
)

// Memory is the default store. With a file path it snapshots to JSON after
// every change (write temp file + rename, so a crash can't corrupt it) —
// perfect for a single-instance free demo; use Postgres to scale out.
type Memory struct {
	mu            sync.Mutex
	path          string
	notifications map[string]*model.Notification
	byIdempotency map[string]string
	templates     map[string]*model.Template
}

type snapshot struct {
	Notifications []*model.Notification `json:"notifications"`
	Templates     []*model.Template     `json:"templates"`
	// Webhook secrets are excluded from API JSON but must survive restarts.
	Secrets map[string]string `json:"secrets,omitempty"`
}

func NewMemory(path string) (*Memory, error) {
	m := &Memory{
		path:          path,
		notifications: map[string]*model.Notification{},
		byIdempotency: map[string]string{},
		templates:     map[string]*model.Template{},
	}
	if path == "" {
		return m, nil
	}
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	var s snapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	for _, n := range s.Notifications {
		n.WebhookSecret = s.Secrets[n.ID]
		// A crash mid-delivery leaves "processing" rows; make them retryable.
		if n.Status == model.StatusProcessing {
			n.Status = model.StatusPending
		}
		m.notifications[n.ID] = n
		if n.IdempotencyKey != "" {
			m.byIdempotency[n.IdempotencyKey] = n.ID
		}
	}
	for _, t := range s.Templates {
		m.templates[t.ID] = t
	}
	return m, nil
}

// persistLocked snapshots state; caller must hold m.mu.
func (m *Memory) persistLocked() {
	if m.path == "" {
		return
	}
	s := snapshot{Secrets: map[string]string{}}
	for _, n := range m.notifications {
		s.Notifications = append(s.Notifications, n)
		if n.WebhookSecret != "" {
			s.Secrets[n.ID] = n.WebhookSecret
		}
	}
	for _, t := range m.templates {
		s.Templates = append(s.Templates, t)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(m.path), 0o755); err != nil {
		return
	}
	tmp := m.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err == nil {
		_ = os.Rename(tmp, m.path)
	}
}

func clone(n *model.Notification) *model.Notification {
	c := *n
	c.Attempts = append(make([]model.Attempt, 0, len(n.Attempts)), n.Attempts...)
	if n.Metadata != nil {
		c.Metadata = map[string]string{}
		for k, v := range n.Metadata {
			c.Metadata[k] = v
		}
	}
	return &c
}

func (m *Memory) CreateNotification(_ context.Context, n *model.Notification) (*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n.IdempotencyKey != "" {
		if id, ok := m.byIdempotency[n.IdempotencyKey]; ok {
			return clone(m.notifications[id]), ErrDuplicate
		}
	}
	m.notifications[n.ID] = clone(n)
	if n.IdempotencyKey != "" {
		m.byIdempotency[n.IdempotencyKey] = n.ID
	}
	m.persistLocked()
	return clone(n), nil
}

func (m *Memory) GetNotification(_ context.Context, id string) (*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.notifications[id]
	if !ok {
		return nil, ErrNotFound
	}
	return clone(n), nil
}

func (m *Memory) ListNotifications(_ context.Context, f Filter) ([]*model.Notification, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var all []*model.Notification
	for _, n := range m.notifications {
		if f.Status != "" && n.Status != f.Status {
			continue
		}
		if f.Channel != "" && n.Channel != f.Channel {
			continue
		}
		all = append(all, n)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].CreatedAt.After(all[j].CreatedAt) })
	total := len(all)
	if f.Offset > total {
		return nil, total, nil
	}
	all = all[f.Offset:]
	if f.Limit > 0 && len(all) > f.Limit {
		all = all[:f.Limit]
	}
	out := make([]*model.Notification, len(all))
	for i, n := range all {
		out[i] = clone(n)
	}
	return out, total, nil
}

func (m *Memory) Claim(_ context.Context, id string) (*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.notifications[id]
	if !ok {
		return nil, ErrNotFound
	}
	if n.Status != model.StatusPending {
		return nil, ErrNotFound // another worker already claimed it
	}
	n.Status = model.StatusProcessing
	n.UpdatedAt = time.Now()
	m.persistLocked()
	return clone(n), nil
}

func (m *Memory) Save(_ context.Context, n *model.Notification) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.notifications[n.ID]; !ok {
		return ErrNotFound
	}
	n.UpdatedAt = time.Now()
	m.notifications[n.ID] = clone(n)
	m.persistLocked()
	return nil
}

func (m *Memory) DuePending(_ context.Context, now time.Time, limit int) ([]*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var due []*model.Notification
	for _, n := range m.notifications {
		if n.Status == model.StatusPending && !n.NextAttemptAt.After(now) {
			due = append(due, n)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].Priority != due[j].Priority {
			return due[i].Priority > due[j].Priority
		}
		return due[i].NextAttemptAt.Before(due[j].NextAttemptAt)
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	out := make([]*model.Notification, len(due))
	for i, n := range due {
		out[i] = clone(n)
	}
	return out, nil
}

func (m *Memory) CreateTemplate(_ context.Context, t *model.Template) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := *t
	m.templates[t.ID] = &c
	m.persistLocked()
	return nil
}

func (m *Memory) GetTemplate(_ context.Context, id string) (*model.Template, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.templates[id]
	if !ok {
		return nil, ErrNotFound
	}
	c := *t
	return &c, nil
}

func (m *Memory) ListTemplates(_ context.Context) ([]*model.Template, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*model.Template, 0, len(m.templates))
	for _, t := range m.templates {
		c := *t
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) DeleteTemplate(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.templates[id]; !ok {
		return ErrNotFound
	}
	delete(m.templates, id)
	m.persistLocked()
	return nil
}

func (m *Memory) Stats(_ context.Context) (Stats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Stats{ByStatus: map[string]int{}, ByChannel: map[string]int{}}
	for _, n := range m.notifications {
		s.Total++
		s.ByStatus[string(n.Status)]++
		s.ByChannel[string(n.Channel)]++
	}
	return s, nil
}

func (m *Memory) Ping(context.Context) error { return nil }
func (m *Memory) Close() error               { return nil }
