package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/metrics"
	"github.com/xSAMRATx/notifyhub/internal/model"
	"github.com/xSAMRATx/notifyhub/internal/queue"
	"github.com/xSAMRATx/notifyhub/internal/store"
)

type fakeSender struct {
	failuresLeft int
	calls        int
}

func (f *fakeSender) Send(context.Context, *model.Notification) error {
	f.calls++
	if f.failuresLeft > 0 {
		f.failuresLeft--
		return errors.New("boom")
	}
	return nil
}

func setup(t *testing.T, s *fakeSender, maxAttempts int) (*Worker, store.Store, string) {
	t.Helper()
	st, _ := store.NewMemory("")
	now := time.Now()
	n := &model.Notification{
		ID: "ntf_1", Channel: model.ChannelEmail, Recipient: "a@example.com",
		Body: "hi", Status: model.StatusPending, Attempts: []model.Attempt{},
		MaxAttempts: maxAttempts, NextAttemptAt: now, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := st.CreateNotification(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	w := New(st, queue.NewMemory(10), s, metrics.New(),
		slog.New(slog.NewTextHandler(io.Discard, nil)), 1)
	w.BackoffBase = time.Millisecond
	return w, st, n.ID
}

// Workflow: success on first try -> delivered, one attempt recorded.
func TestDeliverSuccess(t *testing.T) {
	w, st, id := setup(t, &fakeSender{}, 5)
	w.Process(context.Background(), id)
	n, _ := st.GetNotification(context.Background(), id, "")
	if n.Status != model.StatusDelivered || len(n.Attempts) != 1 || n.DeliveredAt == nil {
		t.Fatalf("got %+v", n)
	}
}

// Workflow: failure -> back to pending with a future retry time;
// after MaxAttempts -> dead-letter (failed), attempts kept for audit.
func TestRetryThenDeadLetter(t *testing.T) {
	s := &fakeSender{failuresLeft: 99}
	w, st, id := setup(t, s, 2)
	ctx := context.Background()

	w.Process(ctx, id)
	n, _ := st.GetNotification(ctx, id, "")
	if n.Status != model.StatusPending || len(n.Attempts) != 1 {
		t.Fatalf("after 1st failure: %+v", n)
	}
	// Make it due again and process the final attempt.
	n.NextAttemptAt = time.Now().Add(-time.Second)
	_ = st.Save(ctx, n, model.StatusPending)
	w.Process(ctx, id)
	n, _ = st.GetNotification(ctx, id, "")
	if n.Status != model.StatusFailed || len(n.Attempts) != 2 {
		t.Fatalf("after final failure: %+v", n)
	}
	if n.Attempts[0].Error == "" {
		t.Fatal("attempt error must be recorded")
	}
}

// Workflow: a scheduled (future) notification is not sent early.
func TestScheduledNotSentEarly(t *testing.T) {
	s := &fakeSender{}
	w, st, id := setup(t, s, 5)
	ctx := context.Background()
	n, _ := st.GetNotification(ctx, id, "")
	n.NextAttemptAt = time.Now().Add(time.Hour)
	_ = st.Save(ctx, n, model.StatusPending)

	w.Process(ctx, id)
	if s.calls != 0 {
		t.Fatal("sent before scheduled time")
	}
	n, _ = st.GetNotification(ctx, id, "")
	if n.Status != model.StatusPending {
		t.Fatalf("want pending, got %s", n.Status)
	}
}

type ctxSender struct{}

func (ctxSender) Send(ctx context.Context, _ *model.Notification) error {
	return ctx.Err()
}

// Workflow: shutdown interrupting a send is not a delivery failure — the
// notification goes back to pending with no attempt burned.
func TestShutdownInterruptDoesNotBurnAttempt(t *testing.T) {
	st, _ := store.NewMemory("")
	now := time.Now()
	n := &model.Notification{
		ID: "ntf_1", Channel: model.ChannelEmail, Recipient: "a@example.com",
		Body: "hi", Status: model.StatusPending, Attempts: []model.Attempt{},
		MaxAttempts: 5, NextAttemptAt: now, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := st.CreateNotification(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	w := New(st, queue.NewMemory(10), ctxSender{}, metrics.New(),
		slog.New(slog.NewTextHandler(io.Discard, nil)), 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.Process(ctx, n.ID)

	got, _ := st.GetNotification(context.Background(), n.ID, "")
	if got.Status != model.StatusPending || len(got.Attempts) != 0 {
		t.Fatalf("want pending with 0 attempts, got %s with %d", got.Status, len(got.Attempts))
	}
}

// Workflow: the poller must not re-queue the same due row every second
// while workers are busy, but must recover it after the window passes.
func TestMarkEnqueuedDedupesWithinWindow(t *testing.T) {
	w, _, _ := setup(t, &fakeSender{}, 5)
	now := time.Now()
	if !w.markEnqueued("ntf_1", now) {
		t.Fatal("first enqueue must pass")
	}
	if w.markEnqueued("ntf_1", now.Add(time.Second)) {
		t.Fatal("duplicate within window must be skipped")
	}
	if !w.markEnqueued("ntf_2", now.Add(time.Second)) {
		t.Fatal("a different id must pass")
	}
	if !w.markEnqueued("ntf_1", now.Add(11*time.Second)) {
		t.Fatal("after the window the row must be recoverable")
	}
}
