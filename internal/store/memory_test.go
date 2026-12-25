package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/model"
)

func sample(id, idem string) *model.Notification {
	now := time.Now()
	return &model.Notification{
		ID: id, Channel: model.ChannelEmail, Recipient: "a@example.com",
		Body: "hi", Status: model.StatusPending, Attempts: []model.Attempt{},
		MaxAttempts: 5, NextAttemptAt: now, IdempotencyKey: idem,
		CreatedAt: now, UpdatedAt: now,
	}
}

// Workflow: same Idempotency-Key twice -> one notification, second call
// returns the original with ErrDuplicate (safe client retry).
func TestIdempotency(t *testing.T) {
	m, _ := NewMemory("")
	ctx := context.Background()
	if _, err := m.CreateNotification(ctx, sample("ntf_1", "order-1")); err != nil {
		t.Fatal(err)
	}
	dup, err := m.CreateNotification(ctx, sample("ntf_2", "order-1"))
	if !errors.Is(err, ErrDuplicate) || dup.ID != "ntf_1" {
		t.Fatalf("got %+v, %v", dup, err)
	}
}

// Workflow: two workers race to claim; exactly one wins.
func TestClaimOnce(t *testing.T) {
	m, _ := NewMemory("")
	ctx := context.Background()
	_, _ = m.CreateNotification(ctx, sample("ntf_1", ""))
	if _, err := m.Claim(ctx, "ntf_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Claim(ctx, "ntf_1"); err == nil {
		t.Fatal("second claim must fail")
	}
}

// Workflow: file store survives restart, and a notification left in
// "processing" by a crash becomes pending again.
func TestFilePersistenceAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.json")
	m, _ := NewMemory(path)
	ctx := context.Background()
	_, _ = m.CreateNotification(ctx, sample("ntf_1", "k1"))
	_, _ = m.Claim(ctx, "ntf_1") // now processing, as if crashed mid-send

	reopened, err := NewMemory(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := reopened.GetNotification(ctx, "ntf_1")
	if err != nil {
		t.Fatal(err)
	}
	if n.Status != model.StatusPending {
		t.Fatalf("want pending after recovery, got %s", n.Status)
	}
}
