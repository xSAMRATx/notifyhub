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
)

type Filter struct {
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
	// CreateNotification inserts n. If n.IdempotencyKey was already used it
	// returns the original notification and ErrDuplicate, so a client retry
	// never sends the same notification twice.
	CreateNotification(ctx context.Context, n *model.Notification) (*model.Notification, error)
	GetNotification(ctx context.Context, id string) (*model.Notification, error)
	ListNotifications(ctx context.Context, f Filter) ([]*model.Notification, int, error)
	// Claim atomically moves pending -> processing. Only one worker wins,
	// which is what makes multi-worker / multi-instance delivery safe.
	Claim(ctx context.Context, id string) (*model.Notification, error)
	// Save persists status/attempts/schedule changes after processing.
	Save(ctx context.Context, n *model.Notification) error
	// DuePending returns pending notifications whose time has come
	// (scheduled sends and retries), oldest first.
	DuePending(ctx context.Context, now time.Time, limit int) ([]*model.Notification, error)

	CreateTemplate(ctx context.Context, t *model.Template) error
	GetTemplate(ctx context.Context, id string) (*model.Template, error)
	ListTemplates(ctx context.Context) ([]*model.Template, error)
	DeleteTemplate(ctx context.Context, id string) error

	Stats(ctx context.Context) (Stats, error)
	Ping(ctx context.Context) error
	Close() error
}
