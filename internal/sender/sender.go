// Package sender delivers one notification on its channel.
// Webhook is real HTTP with an HMAC signature; email is real SMTP when
// configured (otherwise logged); SMS is a log/demo channel because real
// SMS needs a paid provider — the interface is where one would plug in.
package sender

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/smtp"
	"strconv"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/config"
	"github.com/xSAMRATx/notifyhub/internal/model"
)

type Sender interface {
	Send(ctx context.Context, n *model.Notification) error
}

type Multi struct {
	cfg    config.Config
	client *http.Client
	log    *slog.Logger
}

func New(cfg config.Config, log *slog.Logger) *Multi {
	return &Multi{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.WebhookTimeout},
		log:    log,
	}
}

func (s *Multi) Send(ctx context.Context, n *model.Notification) error {
	switch n.Channel {
	case model.ChannelWebhook:
		return s.webhook(ctx, n)
	case model.ChannelEmail:
		return s.email(n)
	case model.ChannelSMS:
		s.log.Info("sms (demo log channel)", "to", n.Recipient, "body", n.Body)
		return nil
	default:
		return fmt.Errorf("unknown channel %q", n.Channel)
	}
}

// Sign returns the webhook signature header value for a payload, so
// receivers (and tests) can verify a delivery really came from NotifyHub.
func Sign(secret string, payload []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(payload)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

func (s *Multi) webhook(ctx context.Context, n *model.Notification) error {
	payload, err := json.Marshal(map[string]any{
		"id": n.ID, "channel": n.Channel, "recipient": n.Recipient,
		"subject": n.Subject, "body": n.Body, "metadata": n.Metadata,
		"attempt": len(n.Attempts) + 1, "created_at": n.CreatedAt,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.Recipient, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "NotifyHub/1.0")
	req.Header.Set("X-NotifyHub-Notification", n.ID)
	if n.WebhookSecret != "" {
		req.Header.Set("X-NotifyHub-Signature", Sign(n.WebhookSecret, payload))
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}
	return nil
}

func (s *Multi) email(n *model.Notification) error {
	if s.cfg.SMTPHost == "" {
		s.log.Info("email (SMTP not configured, logged)", "to", n.Recipient, "subject", n.Subject)
		return nil
	}
	addr := net.JoinHostPort(s.cfg.SMTPHost, strconv.Itoa(s.cfg.SMTPPort))
	msg := []byte("From: " + s.cfg.SMTPFrom + "\r\nTo: " + n.Recipient +
		"\r\nSubject: " + n.Subject + "\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n" + n.Body)
	var auth smtp.Auth
	if s.cfg.SMTPUsername != "" {
		auth = smtp.PlainAuth("", s.cfg.SMTPUsername, s.cfg.SMTPPassword, s.cfg.SMTPHost)
	}
	// net/smtp has no context support; the dial timeout bounds the call.
	d := net.Dialer{Timeout: 10 * time.Second}
	conn, err := d.Dial("tcp", addr)
	if err != nil {
		return err
	}
	c, err := smtp.NewClient(conn, s.cfg.SMTPHost)
	if err != nil {
		return err
	}
	defer c.Close()
	if ok, _ := c.Extension("STARTTLS"); ok {
		if err := c.StartTLS(nil); err != nil {
			return err
		}
	}
	if auth != nil {
		if err := c.Auth(auth); err != nil {
			return err
		}
	}
	if err := c.Mail(s.cfg.SMTPFrom); err != nil {
		return err
	}
	if err := c.Rcpt(n.Recipient); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(msg); err != nil {
		return err
	}
	return w.Close()
}
