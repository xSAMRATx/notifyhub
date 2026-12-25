// Package worker runs the delivery loop: claim -> send -> record attempt.
// Failures retry with exponential backoff; after MaxAttempts the
// notification lands in the dead-letter state (status=failed) where it
// can be inspected and manually retried through the API.
package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/metrics"
	"github.com/xSAMRATx/notifyhub/internal/model"
	"github.com/xSAMRATx/notifyhub/internal/queue"
	"github.com/xSAMRATx/notifyhub/internal/sender"
	"github.com/xSAMRATx/notifyhub/internal/store"
)

type Worker struct {
	store   store.Store
	queue   queue.Queue
	sender  sender.Sender
	metrics *metrics.Metrics
	log     *slog.Logger
	count   int
	// BackoffBase is small in tests, 30s in production wiring.
	BackoffBase time.Duration
}

func New(st store.Store, q queue.Queue, s sender.Sender, m *metrics.Metrics, log *slog.Logger, count int) *Worker {
	if count < 1 {
		count = 1
	}
	return &Worker{store: st, queue: q, sender: s, metrics: m, log: log,
		count: count, BackoffBase: 30 * time.Second}
}

// Run starts the worker pool plus the due-poller and blocks until ctx ends.
func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < w.count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.poll(ctx)
	}()
	wg.Wait()
}

// poll re-enqueues due pending rows: scheduled sends, retries, and any
// message a queue lost. This is what makes delivery at-least-once.
func (w *Worker) poll(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			due, err := w.store.DuePending(ctx, now, 100)
			if err != nil {
				continue
			}
			for _, n := range due {
				_ = w.queue.Enqueue(ctx, n.ID)
			}
		}
	}
}

func (w *Worker) loop(ctx context.Context) {
	for {
		id, err := w.queue.Dequeue(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if id == "" {
			continue
		}
		w.Process(ctx, id)
	}
}

// Process delivers one notification by ID. Exported so tests (and a future
// admin "deliver now" action) can drive it directly.
func (w *Worker) Process(ctx context.Context, id string) {
	n, err := w.store.Claim(ctx, id)
	if err != nil {
		return // not pending anymore: another worker has it, or it was cancelled
	}
	if n.NextAttemptAt.After(time.Now()) {
		// Scheduled for later: put it back; the poller will re-enqueue.
		n.Status = model.StatusPending
		_ = w.store.Save(ctx, n)
		return
	}
	start := time.Now()
	sendErr := w.sender.Send(ctx, n)
	attempt := model.Attempt{
		Number:    len(n.Attempts) + 1,
		At:        start,
		Success:   sendErr == nil,
		LatencyMS: time.Since(start).Milliseconds(),
	}
	if sendErr != nil {
		attempt.Error = sendErr.Error()
	}
	n.Attempts = append(n.Attempts, attempt)

	switch {
	case sendErr == nil:
		now := time.Now()
		n.Status = model.StatusDelivered
		n.DeliveredAt = &now
		w.metrics.Inc("notifyhub_delivered_total")
		w.log.Info("delivered", "id", n.ID, "channel", n.Channel, "attempt", attempt.Number)
	case len(n.Attempts) >= n.MaxAttempts:
		n.Status = model.StatusFailed
		w.metrics.Inc("notifyhub_failed_total")
		w.log.Warn("dead-letter", "id", n.ID, "error", sendErr)
	default:
		n.Status = model.StatusPending
		n.NextAttemptAt = time.Now().Add(w.backoff(len(n.Attempts)))
		w.metrics.Inc("notifyhub_retries_total")
		w.log.Warn("retry scheduled", "id", n.ID, "attempt", attempt.Number, "error", sendErr)
	}
	if err := w.store.Save(ctx, n); err != nil {
		w.log.Error("save after delivery failed", "id", n.ID, "error", err)
	}
}

// backoff: base, 2x, 4x, ... capped at 30 minutes.
func (w *Worker) backoff(attempt int) time.Duration {
	d := w.BackoffBase << (attempt - 1)
	if d > 30*time.Minute || d <= 0 {
		return 30 * time.Minute
	}
	return d
}
