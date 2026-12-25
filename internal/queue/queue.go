// Package queue carries notification IDs to workers. The store remains
// the source of truth: a poller re-enqueues due pending rows, so a lost
// queue message (restart, Redis flush) delays delivery, never loses it.
package queue

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

type Queue interface {
	Enqueue(ctx context.Context, id string) error
	// Dequeue blocks until an ID is available or ctx ends.
	Dequeue(ctx context.Context) (string, error)
	Ping(ctx context.Context) error
	Close() error
}

// Memory is an in-process buffered queue — the zero-setup default.
type Memory struct{ ch chan string }

func NewMemory(buffer int) *Memory {
	if buffer < 0 {
		buffer = 0
	}
	return &Memory{ch: make(chan string, buffer)}
}

func (m *Memory) Enqueue(ctx context.Context, id string) error {
	select {
	case m.ch <- id:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil // full: the poller will re-enqueue from the store
	}
}

func (m *Memory) Dequeue(ctx context.Context) (string, error) {
	select {
	case id := <-m.ch:
		return id, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (m *Memory) Ping(context.Context) error { return nil }
func (m *Memory) Close() error               { return nil }

// Redis shares the queue across instances when REDIS_URL is set.
type Redis struct {
	client *redis.Client
	key    string
}

func NewRedis(url string) (*Redis, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	return &Redis{client: redis.NewClient(opts), key: "notifyhub:queue"}, nil
}

func (r *Redis) Enqueue(ctx context.Context, id string) error {
	return r.client.RPush(ctx, r.key, id).Err()
}

func (r *Redis) Dequeue(ctx context.Context) (string, error) {
	res, err := r.client.BLPop(ctx, 5*time.Second, r.key).Result()
	if err == redis.Nil {
		return "", nil // timeout: caller loops and checks ctx
	}
	if err != nil {
		return "", err
	}
	return res[1], nil
}

func (r *Redis) Ping(ctx context.Context) error { return r.client.Ping(ctx).Err() }
func (r *Redis) Close() error                   { return r.client.Close() }
