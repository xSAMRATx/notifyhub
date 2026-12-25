// Package store defines the repository interface and its implementations:
// a file-backed in-memory store (default, zero setup) and Postgres
// (when DATABASE_URL is set). Business code only sees this interface.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/model"
)

var (
	ErrNotFound  = errors.New("not found")
	ErrDuplicate = errors.New("duplicate idempotency key")
	// ErrConflict means the row changed status between read and write
	// (e.g. a worker claimed it while the API tried to cancel it).
	ErrConflict = errors.New("status changed concurrently")
)

type Filter struct {
	Owner   string // only this caller's notifications
	Status  model.Status
	Channel model.Channel
	Limit   int
	Offset  int
}

type Stats struct {
	Total     int            `json:"total"`
	ByStatus  map[string]int `json:"by_status"`
	ByChannel map[string]int `json:"by_channel"`
}

type Store interface {
	// CreateNotification inserts n. If the same owner already used
	// n.IdempotencyKey it returns the original notification and
	// ErrDuplicate, so a client retry never sends twice. The same key
	// under a different owner is a different notification.
	CreateNotification(ctx context.Context, n *model.Notification) (*model.Notification, error)
	// GetNotification is owner-scoped: another caller's notification is
	// reported as not found, never leaked.
	GetNotification(ctx context.Context, id, owner string) (*model.Notification, error)
	ListNotifications(ctx context.Context, f Filter) ([]*model.Notification, int, error)
	// Claim atomically moves pending -> processing. Only one worker wins,
	// which is what makes multi-worker / multi-instance delivery safe.
	Claim(ctx context.Context, id string) (*model.Notification, error)
	// Save persists status/attempts/schedule changes, but only while the
	// row is still in the expected status. That makes check-then-write
	// (cancel vs claim, retry vs claim) race-free: the loser gets
	// ErrConflict instead of overwriting the winner.
	Save(ctx context.Context, n *model.Notification, expected model.Status) error
	// DuePending returns pending notifications whose time has come
	// (scheduled sends and retries), oldest first.
	DuePending(ctx context.Context, now time.Time, limit int) ([]*model.Notification, error)
	// RecoverStale returns notifications stuck in processing since before
	// cutoff (their worker crashed mid-send) to pending. Only stale rows
	// are touched, so a starting instance never steals another instance's
	// in-flight deliveries.
	RecoverStale(ctx context.Context, cutoff time.Time) error

	CreateTemplate(ctx context.Context, t *model.Template) error
	GetTemplate(ctx context.Context, id, owner string) (*model.Template, error)
	ListTemplates(ctx context.Context, owner string) ([]*model.Template, error)
	DeleteTemplate(ctx context.Context, id, owner string) error

	// Stats counts one owner's notifications; owner "" counts all owners
	// (used only for the global /metrics gauges).
	Stats(ctx context.Context, owner string) (Stats, error)
	Ping(ctx context.Context) error
	Close() error
}
