// Package model holds the domain types and their validation rules.
// It has no dependencies on storage or HTTP, so every layer can share it.
package model

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"strings"
	"time"
)

type Channel string

const (
	ChannelWebhook Channel = "webhook"
	ChannelEmail   Channel = "email"
	ChannelSMS     Channel = "sms"
)

func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusProcessing, StatusDelivered, StatusFailed, StatusCancelled:
		return true
	}
	return false
}

func (c Channel) Valid() bool {
	return c == ChannelWebhook || c == ChannelEmail || c == ChannelSMS
}

type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusDelivered  Status = "delivered"
	StatusFailed     Status = "failed" // dead-letter: retries exhausted
	StatusCancelled  Status = "cancelled"
)

// Attempt is one delivery try, kept on the notification for audit/debug.
type Attempt struct {
	Number    int       `json:"number"`
	At        time.Time `json:"at"`
	Success   bool      `json:"success"`
	Error     string    `json:"error,omitempty"`
	LatencyMS int64     `json:"latency_ms"`
}

type Notification struct {
	ID string `json:"id"`
	// Owner is the API-key name that created it. Every caller only sees its
	// own notifications/templates, and idempotency keys are scoped per owner.
	Owner          string            `json:"-"`
	Channel        Channel           `json:"channel"`
	Recipient      string            `json:"recipient"`
	Subject        string            `json:"subject,omitempty"`
	Body           string            `json:"body"`
	Status         Status            `json:"status"`
	Priority       int               `json:"priority"` // higher = sooner (informational ordering)
	Attempts       []Attempt         `json:"attempts"`
	MaxAttempts    int               `json:"max_attempts"`
	NextAttemptAt  time.Time         `json:"next_attempt_at"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	WebhookSecret  string            `json:"-"` // never returned by the API
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
	DeliveredAt    *time.Time        `json:"delivered_at,omitempty"`
}

type Template struct {
	ID        string    `json:"id"`
	Owner     string    `json:"-"` // API-key name that created it (see Notification.Owner)
	Name      string    `json:"name"`
	Subject   string    `json:"subject,omitempty"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// NewID returns a random 128-bit hex id with a readable prefix, e.g. ntf_ab12...
func NewID(prefix string) string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand failing means the platform is broken
	}
	return prefix + "_" + hex.EncodeToString(b)
}

var ErrValidation = errors.New("validation error")

func validationf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrValidation, fmt.Sprintf(format, args...))
}

// Validate checks a notification before it is accepted into the queue.
func (n *Notification) Validate() error {
	if !n.Channel.Valid() {
		return validationf("channel must be webhook, email or sms")
	}
	n.Recipient = strings.TrimSpace(n.Recipient)
	if n.Recipient == "" {
		return validationf("recipient is required")
	}
	if len(n.Recipient) > 2048 {
		return validationf("recipient is too long (max 2048 chars)")
	}
	// A CR/LF in the subject would inject extra SMTP headers (e.g. a hidden
	// Bcc) when the email sender builds the message.
	if strings.ContainsAny(n.Subject, "\r\n") {
		return validationf("subject must not contain line breaks")
	}
	if len(n.Subject) > 1000 {
		return validationf("subject is too long (max 1000 chars)")
	}
	if strings.TrimSpace(n.Body) == "" {
		return validationf("body is required")
	}
	if len(n.Body) > 100_000 {
		return validationf("body is too large (max 100000 chars)")
	}
	if len(n.Metadata) > 50 {
		return validationf("metadata is limited to 50 entries")
	}
	for key, value := range n.Metadata {
		if len(key) > 100 || len(value) > 1000 {
			return validationf("metadata keys are limited to 100 chars and values to 1000 chars")
		}
	}
	if len(n.WebhookSecret) > 512 {
		return validationf("webhook_secret is too long (max 512 chars)")
	}
	if n.Priority < -100 || n.Priority > 100 {
		return validationf("priority must be between -100 and 100")
	}
	switch n.Channel {
	case ChannelWebhook:
		u, err := url.Parse(n.Recipient)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return validationf("recipient must be an http(s) URL for webhook channel")
		}
		if u.User != nil {
			return validationf("webhook URL must not contain credentials")
		}
	case ChannelEmail:
		addr, err := mail.ParseAddress(n.Recipient)
		// Bare address only: "Name <a@b>" would break the SMTP envelope.
		if err != nil || addr.Address != n.Recipient {
			return validationf("recipient must be a valid email address")
		}
	case ChannelSMS:
		digits := strings.TrimPrefix(n.Recipient, "+")
		if len(digits) < 7 || len(digits) > 15 {
			return validationf("recipient must be a phone number (7-15 digits, optional +)")
		}
		for _, r := range digits {
			if r < '0' || r > '9' {
				return validationf("recipient must be a phone number (digits only)")
			}
		}
	}
	if n.MaxAttempts < 0 || n.MaxAttempts > 10 {
		return validationf("max_attempts must be between 1 and 10")
	}
	return nil
}

func (t *Template) Validate() error {
	if strings.TrimSpace(t.Name) == "" {
		return validationf("name is required")
	}
	if len(t.Name) > 200 {
		return validationf("name is too long (max 200 chars)")
	}
	if strings.ContainsAny(t.Subject, "\r\n") {
		return validationf("subject must not contain line breaks")
	}
	if len(t.Subject) > 1000 {
		return validationf("subject is too long (max 1000 chars)")
	}
	if strings.TrimSpace(t.Body) == "" {
		return validationf("body is required")
	}
	if len(t.Body) > 100_000 {
		return validationf("body is too large (max 100000 chars)")
	}
	return nil
}

// Render replaces {{key}} placeholders (spaces inside the braces are OK).
// It scans the original text once, so a variable value that itself contains
// "{{other}}" is inserted literally and never re-substituted. Unknown keys
// are left as-is so a missing variable is visible instead of silently blank.
func Render(text string, vars map[string]string) string {
	var b strings.Builder
	for {
		open := strings.Index(text, "{{")
		if open < 0 {
			b.WriteString(text)
			return b.String()
		}
		close := strings.Index(text[open+2:], "}}")
		if close < 0 {
			b.WriteString(text)
			return b.String()
		}
		close += open + 2
		key := strings.TrimSpace(text[open+2 : close])
		value, ok := vars[key]
		b.WriteString(text[:open])
		if ok && key != "" {
			b.WriteString(value)
		} else {
			b.WriteString(text[open : close+2])
		}
		text = text[close+2:]
	}
}
