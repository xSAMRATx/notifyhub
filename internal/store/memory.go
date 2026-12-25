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
// every change (write temp file + fsync + rename, so a crash can't corrupt
// it) — perfect for a single-instance free demo; use Postgres to scale out.
// A failed snapshot is returned as an error and the change is rolled back,
// so the API never reports success for data that would vanish on restart.
type Memory struct {
	mu            sync.Mutex
	path          string
	notifications map[string]*model.Notification
	byIdempotency map[string]string // owner + "\x00" + key -> notification ID
	templates     map[string]*model.Template
}

type snapshot struct {
	Notifications []*model.Notification `json:"notifications"`
	Templates     []*model.Template     `json:"templates"`
	// Owner and webhook secret are excluded from API JSON (json:"-") but
	// must survive restarts, so they are stored alongside, keyed by ID.
	Owners  map[string]string `json:"owners,omitempty"`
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
		n.Owner = s.Owners[n.ID]
		n.WebhookSecret = s.Secrets[n.ID]
		// A crash mid-delivery leaves "processing" rows; make them retryable.
		// This store is single-instance, so no other worker can own them.
		if n.Status == model.StatusProcessing {
			n.Status = model.StatusPending
		}
		m.notifications[n.ID] = n
		if n.IdempotencyKey != "" {
			m.byIdempotency[idempotencyIndex(n.Owner, n.IdempotencyKey)] = n.ID
		}
	}
	for _, t := range s.Templates {
		t.Owner = s.Owners[t.ID]
		m.templates[t.ID] = t
	}
	return m, nil
}

func idempotencyIndex(owner, key string) string { return owner + "\x00" + key }

// persistLocked snapshots state; caller must hold m.mu.
func (m *Memory) persistLocked() error {
	if m.path == "" {
		return nil
	}
	s := snapshot{Owners: map[string]string{}, Secrets: map[string]string{}}
	for _, n := range m.notifications {
		s.Notifications = append(s.Notifications, n)
		s.Owners[n.ID] = n.Owner
		if n.WebhookSecret != "" {
			s.Secrets[n.ID] = n.WebhookSecret
		}
	}
	for _, t := range m.templates {
		s.Templates = append(s.Templates, t)
		s.Owners[t.ID] = t.Owner
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(m.path), 0o755); err != nil {
		return err
	}
	tmp := m.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, m.path)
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
	if n.DeliveredAt != nil {
		delivered := *n.DeliveredAt
		c.DeliveredAt = &delivered
	}
	return &c
}

func (m *Memory) CreateNotification(_ context.Context, n *model.Notification) (*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n.IdempotencyKey != "" {
		if id, ok := m.byIdempotency[idempotencyIndex(n.Owner, n.IdempotencyKey)]; ok {
			return clone(m.notifications[id]), ErrDuplicate
		}
	}
	m.notifications[n.ID] = clone(n)
	if n.IdempotencyKey != "" {
		m.byIdempotency[idempotencyIndex(n.Owner, n.IdempotencyKey)] = n.ID
	}
	if err := m.persistLocked(); err != nil {
		delete(m.notifications, n.ID)
		delete(m.byIdempotency, idempotencyIndex(n.Owner, n.IdempotencyKey))
		return nil, err
	}
	return clone(n), nil
}

func (m *Memory) GetNotification(_ context.Context, id, owner string) (*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.notifications[id]
	if !ok || n.Owner != owner {
		return nil, ErrNotFound
	}
	return clone(n), nil
}

func (m *Memory) ListNotifications(_ context.Context, f Filter) ([]*model.Notification, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var all []*model.Notification
	for _, n := range m.notifications {
		if n.Owner != f.Owner {
			continue
		}
		if f.Status != "" && n.Status != f.Status {
			continue
		}
		if f.Channel != "" && n.Channel != f.Channel {
			continue
		}
		all = append(all, n)
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].CreatedAt.After(all[j].CreatedAt)
		}
		return all[i].ID > all[j].ID
	})
	total := len(all)
	if f.Offset < 0 {
		f.Offset = 0
	}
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
	if !ok || n.Status != model.StatusPending {
		return nil, ErrNotFound // another worker already claimed it, or gone
	}
	previous := clone(n)
	n.Status = model.StatusProcessing
	n.UpdatedAt = time.Now()
	if err := m.persistLocked(); err != nil {
		m.notifications[id] = previous
		return nil, err
	}
	return clone(n), nil
}

func (m *Memory) Save(_ context.Context, n *model.Notification, expected model.Status) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.notifications[n.ID]
	if !ok {
		return ErrNotFound
	}
	if current.Status != expected {
		return ErrConflict
	}
	n.UpdatedAt = time.Now()
	m.notifications[n.ID] = clone(n)
	if err := m.persistLocked(); err != nil {
		m.notifications[n.ID] = current
		return err
	}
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

func (m *Memory) RecoverStale(_ context.Context, cutoff time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Snapshot first: like every other mutation here, a failed persist
	// rolls back instead of leaving memory ahead of the file.
	previous := map[string]*model.Notification{}
	now := time.Now()
	for _, n := range m.notifications {
		if n.Status == model.StatusProcessing && n.UpdatedAt.Before(cutoff) {
			previous[n.ID] = clone(n)
			n.Status = model.StatusPending
			n.NextAttemptAt = now
			n.UpdatedAt = now
		}
	}
	if len(previous) == 0 {
		return nil
	}
	if err := m.persistLocked(); err != nil {
		for id, n := range previous {
			m.notifications[id] = n
		}
		return err
	}
	return nil
}

func (m *Memory) CreateTemplate(_ context.Context, t *model.Template) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := *t
	m.templates[t.ID] = &c
	if err := m.persistLocked(); err != nil {
		delete(m.templates, t.ID)
		return err
	}
	return nil
}

func (m *Memory) GetTemplate(_ context.Context, id, owner string) (*model.Template, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.templates[id]
	if !ok || t.Owner != owner {
		return nil, ErrNotFound
	}
	c := *t
	return &c, nil
}

func (m *Memory) ListTemplates(_ context.Context, owner string) ([]*model.Template, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*model.Template, 0, len(m.templates))
	for _, t := range m.templates {
		if t.Owner != owner {
			continue
		}
		c := *t
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) DeleteTemplate(_ context.Context, id, owner string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.templates[id]
	if !ok || t.Owner != owner {
		return ErrNotFound
	}
	delete(m.templates, id)
	if err := m.persistLocked(); err != nil {
		m.templates[id] = t
		return err
	}
	return nil
}

func (m *Memory) Stats(_ context.Context, owner string) (Stats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Stats{ByStatus: map[string]int{}, ByChannel: map[string]int{}}
	for _, n := range m.notifications {
		if owner != "" && n.Owner != owner {
			continue
		}
		s.Total++
		s.ByStatus[string(n.Status)]++
		s.ByChannel[string(n.Channel)]++
	}
	return s, nil
}

func (m *Memory) Ping(context.Context) error { return nil }
func (m *Memory) Close() error               { return nil }
