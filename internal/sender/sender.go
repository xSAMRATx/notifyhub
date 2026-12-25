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
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/smtp"
	"strconv"
	"strings"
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
	timeout := cfg.WebhookTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if !cfg.WebhookAllowPrivate {
		// SSRF guard: resolve the host ourselves, refuse non-public
		// addresses, and dial the validated IP directly so a DNS answer
		// cannot change between check and connect (rebinding). No proxy:
		// a proxy would resolve the target out of our sight.
		transport.Proxy = nil
		transport.DialContext = dialPublicOnly
	}
	return &Multi{
		cfg: cfg,
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
			// A redirect could bounce a public URL to an internal one,
			// and webhook receivers should answer directly: 3xx is a
			// delivery failure the worker retries, not a hop to follow.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		log: log,
	}
}

var errPrivateAddress = errors.New("webhook host resolves to a non-public address (set WEBHOOK_ALLOW_PRIVATE=true for local receivers)")

func isPublicIP(ip net.IP) bool {
	return ip != nil && !ip.IsLoopback() && !ip.IsPrivate() &&
		!ip.IsLinkLocalUnicast() && !ip.IsLinkLocalMulticast() &&
		!ip.IsMulticast() && !ip.IsUnspecified()
}

// dialPublicOnly is a net.Dialer-compatible DialContext that only connects
// to public IP addresses.
func dialPublicOnly(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	var ips []net.IP
	if ip := net.ParseIP(host); ip != nil {
		ips = []net.IP{ip}
	} else {
		addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		for _, a := range addrs {
			ips = append(ips, a.IP)
		}
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	var lastErr error
	for _, ip := range ips {
		if !isPublicIP(ip) {
			lastErr = errPrivateAddress
			continue
		}
		conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errPrivateAddress
	}
	return nil, lastErr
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
	// Defense in depth (model validation already rejects these): a CR/LF
	// in any header field would inject extra SMTP headers.
	if strings.ContainsAny(s.cfg.SMTPFrom+n.Recipient+n.Subject, "\r\n") {
		return errors.New("email header contains line breaks")
	}
	addr := net.JoinHostPort(s.cfg.SMTPHost, strconv.Itoa(s.cfg.SMTPPort))
	msg := buildEmailMessage(s.cfg.SMTPFrom, n)
	var auth smtp.Auth
	if s.cfg.SMTPUsername != "" {
		auth = smtp.PlainAuth("", s.cfg.SMTPUsername, s.cfg.SMTPPassword, s.cfg.SMTPHost)
	}
	// net/smtp has no context support; the dial timeout bounds the call.
	d := net.Dialer{Timeout: 10 * time.Second}
	// Port 465 is implicit TLS (TLS from the first byte); other ports start
	// plain and upgrade via STARTTLS below when the server offers it.
	var conn net.Conn
	var err error
	if s.cfg.SMTPPort == 465 {
		conn, err = tls.DialWithDialer(&d, "tcp", addr,
			&tls.Config{ServerName: s.cfg.SMTPHost, MinVersion: tls.VersionTLS12})
	} else {
		conn, err = d.Dial("tcp", addr)
	}
	if err != nil {
		return err
	}
	// Bound the whole SMTP conversation: a hung server must not hold a
	// worker goroutine forever.
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	c, err := smtp.NewClient(conn, s.cfg.SMTPHost)
	if err != nil {
		return err
	}
	defer c.Close()
	if ok, _ := c.Extension("STARTTLS"); ok && s.cfg.SMTPPort != 465 {
		tlsConfig := &tls.Config{ServerName: s.cfg.SMTPHost, MinVersion: tls.VersionTLS12}
		if err := c.StartTLS(tlsConfig); err != nil {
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

// buildEmailMessage renders the RFC 5322 message. The subject is MIME
// encoded-word encoded so non-ASCII (e.g. Bengali) subjects survive
// instead of travelling as raw UTF-8 header bytes.
func buildEmailMessage(from string, n *model.Notification) []byte {
	subject := mime.QEncoding.Encode("utf-8", n.Subject)
	return []byte("From: " + from + "\r\nTo: " + n.Recipient +
		"\r\nSubject: " + subject + "\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n" + n.Body)
}
