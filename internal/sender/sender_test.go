package sender

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/config"
	"github.com/xSAMRATx/notifyhub/internal/model"
)

// Workflow: webhook delivery posts JSON and signs it, so the receiver can
// verify authenticity; a non-2xx response is an error (worker retries).
func TestWebhookSigned(t *testing.T) {
	var gotSignature, gotID string
	var payload map[string]any
	var raw []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ = io.ReadAll(r.Body)
		gotSignature = r.Header.Get("X-NotifyHub-Signature")
		gotID = r.Header.Get("X-NotifyHub-Notification")
		_ = json.Unmarshal(raw, &payload)
		w.WriteHeader(204)
	}))
	defer srv.Close()

	s := New(config.Config{WebhookTimeout: 5 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	n := &model.Notification{ID: "ntf_1", Channel: model.ChannelWebhook,
		Recipient: srv.URL, Body: "order paid", WebhookSecret: "whsec_test",
		CreatedAt: time.Now()}
	if err := s.Send(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	if gotID != "ntf_1" || payload["body"] != "order paid" {
		t.Fatalf("bad delivery: id=%q payload=%v", gotID, payload)
	}
	if gotSignature != Sign("whsec_test", raw) {
		t.Fatalf("signature mismatch: %q", gotSignature)
	}
}

func TestWebhookFailureIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(500)
	}))
	defer srv.Close()
	s := New(config.Config{WebhookTimeout: 5 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	n := &model.Notification{ID: "ntf_2", Channel: model.ChannelWebhook, Recipient: srv.URL, Body: "x"}
	if err := s.Send(context.Background(), n); err == nil {
		t.Fatal("500 response must be an error so the worker retries")
	}
}
