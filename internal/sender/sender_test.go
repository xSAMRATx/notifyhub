package sender

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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

	s := New(config.Config{WebhookTimeout: 5 * time.Second, WebhookAllowPrivate: true},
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
	s := New(config.Config{WebhookTimeout: 5 * time.Second, WebhookAllowPrivate: true},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	n := &model.Notification{ID: "ntf_2", Channel: model.ChannelWebhook, Recipient: srv.URL, Body: "x"}
	if err := s.Send(context.Background(), n); err == nil {
		t.Fatal("500 response must be an error so the worker retries")
	}
}

// Workflow: by default a webhook must not reach loopback/private
// addresses (SSRF), even though the URL itself is well-formed.
func TestWebhookPrivateAddressBlocked(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(200)
	}))
	defer srv.Close()
	s := New(config.Config{WebhookTimeout: 5 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	n := &model.Notification{ID: "ntf_ssrf", Channel: model.ChannelWebhook,
		Recipient: srv.URL, Body: "x"}
	if err := s.Send(context.Background(), n); err == nil {
		t.Fatal("loopback webhook must be blocked by default")
	}
	if called {
		t.Fatal("blocked webhook must never reach the receiver")
	}
}

// Workflow: a 3xx from a webhook receiver is a delivery failure, not a
// hop to follow (a redirect could bounce to an internal address).
func TestWebhookRedirectNotFollowed(t *testing.T) {
	targetCalled := false
	mux := http.NewServeMux()
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/target", http.StatusFound)
	})
	mux.HandleFunc("/target", func(w http.ResponseWriter, _ *http.Request) {
		targetCalled = true
		w.WriteHeader(200)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	s := New(config.Config{WebhookTimeout: 5 * time.Second, WebhookAllowPrivate: true},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	n := &model.Notification{ID: "ntf_redir", Channel: model.ChannelWebhook,
		Recipient: srv.URL + "/start", Body: "x"}
	if err := s.Send(context.Background(), n); err == nil {
		t.Fatal("302 response must be an error so the worker retries")
	}
	if targetCalled {
		t.Fatal("redirect target must not be called")
	}
}

// Workflow: a non-ASCII subject is MIME encoded-word encoded, never raw
// UTF-8 header bytes; ASCII subjects pass through readable.
func TestBuildEmailMessageEncodesSubject(t *testing.T) {
	msg := string(buildEmailMessage("from@example.com", &model.Notification{
		Recipient: "a@example.com", Subject: "আপনার অর্ডার", Body: "hello",
	}))
	if !strings.Contains(msg, "Subject: =?utf-8?q?") {
		t.Fatalf("subject not MIME encoded:\n%s", msg)
	}
	if strings.Contains(msg, "Subject: আপনার") {
		t.Fatalf("raw UTF-8 subject leaked:\n%s", msg)
	}
	plain := string(buildEmailMessage("from@example.com", &model.Notification{
		Recipient: "a@example.com", Subject: "Order paid", Body: "hello",
	}))
	if !strings.Contains(plain, "Subject: Order paid\r\n") {
		t.Fatalf("ascii subject changed:\n%s", plain)
	}
}
