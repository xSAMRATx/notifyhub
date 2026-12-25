package store

import (
	"context"
	"errors"
	"os"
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
	n, err := reopened.GetNotification(ctx, "ntf_1", "")
	if err != nil {
		t.Fatal(err)
	}
	if n.Status != model.StatusPending {
		t.Fatalf("want pending after recovery, got %s", n.Status)
	}
}

// Workflow: two callers are isolated — same Idempotency-Key under another
// owner is a new notification, and neither can read the other's rows.
func TestOwnerIsolation(t *testing.T) {
	m, _ := NewMemory("")
	ctx := context.Background()
	a := sample("ntf_a", "welcome-1")
	a.Owner = "app-a"
	b := sample("ntf_b", "welcome-1")
	b.Owner = "app-b"
	if _, err := m.CreateNotification(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateNotification(ctx, b); err != nil {
		t.Fatalf("same idempotency key, different owner must create: %v", err)
	}
	if _, err := m.GetNotification(ctx, "ntf_a", "app-b"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-owner get must be not found, got %v", err)
	}
	stats, _ := m.Stats(ctx, "app-a")
	if stats.Total != 1 {
		t.Fatalf("stats must be per-owner, got %+v", stats)
	}
}

// Workflow: cancel reads pending, a worker claims first, then the cancel's
// conditional Save must conflict instead of overwriting the claim.
func TestSaveConflict(t *testing.T) {
	m, _ := NewMemory("")
	ctx := context.Background()
	_, _ = m.CreateNotification(ctx, sample("ntf_1", ""))
	stale, _ := m.GetNotification(ctx, "ntf_1", "")
	if _, err := m.Claim(ctx, "ntf_1"); err != nil {
		t.Fatal(err)
	}
	stale.Status = model.StatusCancelled
	if err := m.Save(ctx, stale, model.StatusPending); !errors.Is(err, ErrConflict) {
		t.Fatalf("want ErrConflict, got %v", err)
	}
	n, _ := m.GetNotification(ctx, "ntf_1", "")
	if n.Status != model.StatusProcessing {
		t.Fatalf("claim must survive the losing cancel, got %s", n.Status)
	}
}

// Workflow: a processing row older than the cutoff (crashed worker) goes
// back to pending; a fresh in-flight row is left alone.
func TestRecoverStale(t *testing.T) {
	m, _ := NewMemory("")
	ctx := context.Background()
	_, _ = m.CreateNotification(ctx, sample("ntf_old", ""))
	_, _ = m.CreateNotification(ctx, sample("ntf_new", ""))
	_, _ = m.Claim(ctx, "ntf_old")
	_, _ = m.Claim(ctx, "ntf_new")
	m.mu.Lock()
	m.notifications["ntf_old"].UpdatedAt = time.Now().Add(-10 * time.Minute)
	m.mu.Unlock()

	if err := m.RecoverStale(ctx, time.Now().Add(-2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	old, _ := m.GetNotification(ctx, "ntf_old", "")
	fresh, _ := m.GetNotification(ctx, "ntf_new", "")
	if old.Status != model.StatusPending || fresh.Status != model.StatusProcessing {
		t.Fatalf("old=%s fresh=%s", old.Status, fresh.Status)
	}
}

// Workflow: if the snapshot cannot be written, Create reports the error
// and rolls back instead of pretending the notification is durable.
func TestPersistFailureRollsBack(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := &Memory{
		path:          filepath.Join(blocker, "data.json"),
		notifications: map[string]*model.Notification{},
		byIdempotency: map[string]string{},
		templates:     map[string]*model.Template{},
	}
	ctx := context.Background()
	if _, err := m.CreateNotification(ctx, sample("ntf_1", "k1")); err == nil {
		t.Fatal("unwritable snapshot path must return an error")
	}
	if _, err := m.GetNotification(ctx, "ntf_1", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed create must roll back, got %v", err)
	}
}

// Workflow: RecoverStale with an unwritable snapshot must roll back, like
// every other mutation — memory must not run ahead of the file.
func TestRecoverStalePersistFailureRollsBack(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.json")
	m, err := NewMemory(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	_, _ = m.CreateNotification(ctx, sample("ntf_1", ""))
	_, _ = m.Claim(ctx, "ntf_1")
	m.mu.Lock()
	m.notifications["ntf_1"].UpdatedAt = time.Now().Add(-10 * time.Minute)
	m.mu.Unlock()
	// Make the snapshot unwritable: replace the directory with a file.
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.RecoverStale(ctx, time.Now().Add(-2*time.Minute)); err == nil {
		t.Fatal("want persist error")
	}
	got, _ := m.GetNotification(ctx, "ntf_1", "")
	if got.Status != model.StatusProcessing {
		t.Fatalf("failed recover must roll back, got %s", got.Status)
	}
}
