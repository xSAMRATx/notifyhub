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
	// Recover rows left in "processing" by a crashed instance.
	_, _ = pool.Exec(ctx, `UPDATE notifications SET status='pending' WHERE status='processing'`)
	return &Postgres{pool: pool}, nil
}

const notifCols = `id, channel, recipient, subject, body, status, priority,
	attempts, max_attempts, next_attempt_at, COALESCE(idempotency_key,''),
	metadata, webhook_secret, created_at, updated_at, delivered_at`

func scanNotification(row pgx.Row) (*model.Notification, error) {
	var n model.Notification
	var attempts, metadata []byte
	err := row.Scan(&n.ID, &n.Channel, &n.Recipient, &n.Subject, &n.Body,
		&n.Status, &n.Priority, &attempts, &n.MaxAttempts, &n.NextAttemptAt,
		&n.IdempotencyKey, &metadata, &n.WebhookSecret, &n.CreatedAt,
		&n.UpdatedAt, &n.DeliveredAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal(attempts, &n.Attempts)
	if n.Attempts == nil {
		n.Attempts = []model.Attempt{}
	}
	if len(metadata) > 0 {
		_ = json.Unmarshal(metadata, &n.Metadata)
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
		(id, channel, recipient, subject, body, status, priority, attempts,
		 max_attempts, next_attempt_at, idempotency_key, metadata,
		 webhook_secret, created_at, updated_at, delivered_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
		n.ID, n.Channel, n.Recipient, n.Subject, n.Body, n.Status, n.Priority,
		attempts, n.MaxAttempts, n.NextAttemptAt, idem, metadata,
		n.WebhookSecret, n.CreatedAt, n.UpdatedAt, n.DeliveredAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && n.IdempotencyKey != "" {
			existing, getErr := scanNotification(p.pool.QueryRow(ctx,
				`SELECT `+notifCols+` FROM notifications WHERE idempotency_key=$1`, n.IdempotencyKey))
			if getErr == nil {
				return existing, ErrDuplicate
			}
		}
		return nil, err
	}
	return n, nil
}

func (p *Postgres) GetNotification(ctx context.Context, id string) (*model.Notification, error) {
	return scanNotification(p.pool.QueryRow(ctx,
		`SELECT `+notifCols+` FROM notifications WHERE id=$1`, id))
}

func (p *Postgres) ListNotifications(ctx context.Context, f Filter) ([]*model.Notification, int, error) {
	var total int
	err := p.pool.QueryRow(ctx, `SELECT count(*) FROM notifications
		WHERE ($1='' OR status=$1) AND ($2='' OR channel=$2)`,
		string(f.Status), string(f.Channel)).Scan(&total)
	if err != nil {
		return nil, 0, err
	}
	rows, err := p.pool.Query(ctx, `SELECT `+notifCols+` FROM notifications
		WHERE ($1='' OR status=$1) AND ($2='' OR channel=$2)
		ORDER BY created_at DESC LIMIT $3 OFFSET $4`,
		string(f.Status), string(f.Channel), f.Limit, f.Offset)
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

func (p *Postgres) Save(ctx context.Context, n *model.Notification) error {
	attempts, _ := json.Marshal(n.Attempts)
	tag, err := p.pool.Exec(ctx, `UPDATE notifications SET status=$2,
		attempts=$3, next_attempt_at=$4, delivered_at=$5, updated_at=now()
		WHERE id=$1`, n.ID, n.Status, attempts, n.NextAttemptAt, n.DeliveredAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) DuePending(ctx context.Context, now time.Time, limit int) ([]*model.Notification, error) {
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
		(id, name, subject, body, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6)`,
		t.ID, t.Name, t.Subject, t.Body, t.CreatedAt, t.UpdatedAt)
	return err
}

func (p *Postgres) GetTemplate(ctx context.Context, id string) (*model.Template, error) {
	var t model.Template
	err := p.pool.QueryRow(ctx, `SELECT id, name, subject, body, created_at, updated_at
		FROM templates WHERE id=$1`, id).
		Scan(&t.ID, &t.Name, &t.Subject, &t.Body, &t.CreatedAt, &t.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &t, err
}

func (p *Postgres) ListTemplates(ctx context.Context) ([]*model.Template, error) {
	rows, err := p.pool.Query(ctx, `SELECT id, name, subject, body, created_at, updated_at
		FROM templates ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Template
	for rows.Next() {
		var t model.Template
		if err := rows.Scan(&t.ID, &t.Name, &t.Subject, &t.Body, &t.CreatedAt, &t.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, &t)
	}
	return out, rows.Err()
}

func (p *Postgres) DeleteTemplate(ctx context.Context, id string) error {
	tag, err := p.pool.Exec(ctx, `DELETE FROM templates WHERE id=$1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) Stats(ctx context.Context) (Stats, error) {
	s := Stats{ByStatus: map[string]int{}, ByChannel: map[string]int{}}
	rows, err := p.pool.Query(ctx, `SELECT status, channel, count(*) FROM notifications GROUP BY status, channel`)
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
