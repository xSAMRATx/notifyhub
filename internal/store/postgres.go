package store

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xSAMRATx/notifyhub/internal/model"
)

//go:embed postgres.sql
var schemaSQL string

// Postgres is the scale-out store: same interface, durable and shareable
// by many instances. Claim uses a conditional UPDATE so exactly one
// worker wins each notification.
type Postgres struct{ pool *pgxpool.Pool }

func NewPostgres(ctx context.Context, url string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := pool.Exec(ctx, schemaSQL); err != nil {
		pool.Close()
		return nil, err
	}
	// Rows left in "processing" by a crashed instance are recovered by the
	// worker's stale reaper (RecoverStale), never blanket-reset here: a
	// starting instance must not steal another instance's in-flight sends.
	return &Postgres{pool: pool}, nil
}

const notifCols = `id, owner, channel, recipient, subject, body, status, priority,
	attempts, max_attempts, next_attempt_at, COALESCE(idempotency_key,''),
	metadata, webhook_secret, created_at, updated_at, delivered_at`

func scanNotification(row pgx.Row) (*model.Notification, error) {
	var n model.Notification
	var attempts, metadata []byte
	err := row.Scan(&n.ID, &n.Owner, &n.Channel, &n.Recipient, &n.Subject, &n.Body,
		&n.Status, &n.Priority, &attempts, &n.MaxAttempts, &n.NextAttemptAt,
		&n.IdempotencyKey, &metadata, &n.WebhookSecret, &n.CreatedAt,
		&n.UpdatedAt, &n.DeliveredAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(attempts, &n.Attempts); err != nil {
		return nil, err
	}
	if n.Attempts == nil {
		n.Attempts = []model.Attempt{}
	}
	if len(metadata) > 0 {
		if err := json.Unmarshal(metadata, &n.Metadata); err != nil {
			return nil, err
		}
	}
	return &n, nil
}

func (p *Postgres) CreateNotification(ctx context.Context, n *model.Notification) (*model.Notification, error) {
	attempts, _ := json.Marshal(n.Attempts)
	var metadata []byte
	if n.Metadata != nil {
		metadata, _ = json.Marshal(n.Metadata)
	}
	var idem any
	if n.IdempotencyKey != "" {
		idem = n.IdempotencyKey
	}
	_, err := p.pool.Exec(ctx, `INSERT INTO notifications
		(id, owner, channel, recipient, subject, body, status, priority, attempts,
		 max_attempts, next_attempt_at, idempotency_key, metadata,
		 webhook_secret, created_at, updated_at, delivered_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		n.ID, n.Owner, n.Channel, n.Recipient, n.Subject, n.Body, n.Status, n.Priority,
		attempts, n.MaxAttempts, n.NextAttemptAt, idem, metadata,
		n.WebhookSecret, n.CreatedAt, n.UpdatedAt, n.DeliveredAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && n.IdempotencyKey != "" {
			existing, getErr := scanNotification(p.pool.QueryRow(ctx,
				`SELECT `+notifCols+` FROM notifications WHERE owner=$1 AND idempotency_key=$2`,
				n.Owner, n.IdempotencyKey))
			if getErr == nil {
				return existing, ErrDuplicate
			}
		}
		return nil, err
	}
	return clone(n), nil
}

func (p *Postgres) GetNotification(ctx context.Context, id, owner string) (*model.Notification, error) {
	return scanNotification(p.pool.QueryRow(ctx,
		`SELECT `+notifCols+` FROM notifications WHERE id=$1 AND owner=$2`, id, owner))
}

func (p *Postgres) ListNotifications(ctx context.Context, f Filter) ([]*model.Notification, int, error) {
	var total int
	if f.Limit <= 0 {
		f.Limit = 100
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	err := p.pool.QueryRow(ctx, `SELECT count(*) FROM notifications
		WHERE owner=$1 AND ($2='' OR status=$2) AND ($3='' OR channel=$3)`,
		f.Owner, string(f.Status), string(f.Channel)).Scan(&total)
	if err != nil {
		return nil, 0, err
	}
	rows, err := p.pool.Query(ctx, `SELECT `+notifCols+` FROM notifications
		WHERE owner=$1 AND ($2='' OR status=$2) AND ($3='' OR channel=$3)
		ORDER BY created_at DESC, id DESC LIMIT $4 OFFSET $5`,
		f.Owner, string(f.Status), string(f.Channel), f.Limit, f.Offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []*model.Notification
	for rows.Next() {
		n, err := scanNotification(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, n)
	}
	return out, total, rows.Err()
}

func (p *Postgres) Claim(ctx context.Context, id string) (*model.Notification, error) {
	return scanNotification(p.pool.QueryRow(ctx, `UPDATE notifications
		SET status='processing', updated_at=now()
		WHERE id=$1 AND status='pending' RETURNING `+notifCols, id))
}

func (p *Postgres) Save(ctx context.Context, n *model.Notification, expected model.Status) error {
	attempts, _ := json.Marshal(n.Attempts)
	tag, err := p.pool.Exec(ctx, `UPDATE notifications SET status=$2,
		attempts=$3, next_attempt_at=$4, delivered_at=$5, updated_at=now()
		WHERE id=$1 AND status=$6`,
		n.ID, n.Status, attempts, n.NextAttemptAt, n.DeliveredAt, expected)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		// Either the row is gone or it changed status concurrently.
		if _, err := p.GetNotification(ctx, n.ID, n.Owner); errors.Is(err, ErrNotFound) {
			return ErrNotFound
		}
		return ErrConflict
	}
	return nil
}

func (p *Postgres) RecoverStale(ctx context.Context, cutoff time.Time) error {
	_, err := p.pool.Exec(ctx, `UPDATE notifications
		SET status='pending', next_attempt_at=now(), updated_at=now()
		WHERE status='processing' AND updated_at < $1`, cutoff)
	return err
}

func (p *Postgres) DuePending(ctx context.Context, now time.Time, limit int) ([]*model.Notification, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `SELECT `+notifCols+` FROM notifications
		WHERE status='pending' AND next_attempt_at <= $1
		ORDER BY priority DESC, next_attempt_at ASC LIMIT $2`, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Notification
	for rows.Next() {
		n, err := scanNotification(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (p *Postgres) CreateTemplate(ctx context.Context, t *model.Template) error {
	_, err := p.pool.Exec(ctx, `INSERT INTO templates
		(id, owner, name, subject, body, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		t.ID, t.Owner, t.Name, t.Subject, t.Body, t.CreatedAt, t.UpdatedAt)
	return err
}

func (p *Postgres) GetTemplate(ctx context.Context, id, owner string) (*model.Template, error) {
	var t model.Template
	err := p.pool.QueryRow(ctx, `SELECT id, owner, name, subject, body, created_at, updated_at
		FROM templates WHERE id=$1 AND owner=$2`, id, owner).
		Scan(&t.ID, &t.Owner, &t.Name, &t.Subject, &t.Body, &t.CreatedAt, &t.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &t, err
}

func (p *Postgres) ListTemplates(ctx context.Context, owner string) ([]*model.Template, error) {
	rows, err := p.pool.Query(ctx, `SELECT id, owner, name, subject, body, created_at, updated_at
		FROM templates WHERE owner=$1 ORDER BY created_at DESC`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Template
	for rows.Next() {
		var t model.Template
		if err := rows.Scan(&t.ID, &t.Owner, &t.Name, &t.Subject, &t.Body, &t.CreatedAt, &t.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, &t)
	}
	return out, rows.Err()
}

func (p *Postgres) DeleteTemplate(ctx context.Context, id, owner string) error {
	tag, err := p.pool.Exec(ctx, `DELETE FROM templates WHERE id=$1 AND owner=$2`, id, owner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) Stats(ctx context.Context, owner string) (Stats, error) {
	s := Stats{ByStatus: map[string]int{}, ByChannel: map[string]int{}}
	rows, err := p.pool.Query(ctx, `SELECT status, channel, count(*) FROM notifications
		WHERE ($1='' OR owner=$1) GROUP BY status, channel`, owner)
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var status, channel string
		var count int
		if err := rows.Scan(&status, &channel, &count); err != nil {
			return s, err
		}
		s.Total += count
		s.ByStatus[status] += count
		s.ByChannel[channel] += count
	}
	return s, rows.Err()
}

func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }
func (p *Postgres) Close() error                   { p.pool.Close(); return nil }
