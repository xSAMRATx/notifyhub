// Package httpapi exposes the REST API. Handlers stay thin: parse,
// validate, call store/queue, respond. Delivery logic lives in worker.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/xSAMRATx/notifyhub/api"
	"github.com/xSAMRATx/notifyhub/internal/auth"
	"github.com/xSAMRATx/notifyhub/internal/metrics"
	"github.com/xSAMRATx/notifyhub/internal/model"
	"github.com/xSAMRATx/notifyhub/internal/queue"
	"github.com/xSAMRATx/notifyhub/internal/ratelimit"
	"github.com/xSAMRATx/notifyhub/internal/store"
)

type Server struct {
	store   store.Store
	queue   queue.Queue
	keys    *auth.Keys
	limiter *ratelimit.Limiter
	metrics *metrics.Metrics
	log     *slog.Logger
}

func New(st store.Store, q queue.Queue, keys *auth.Keys, limiter *ratelimit.Limiter, m *metrics.Metrics, log *slog.Logger) *Server {
	return &Server{store: st, queue: q, keys: keys, limiter: limiter, metrics: m, log: log}
}

type ctxKey string

const (
	callerKey    ctxKey = "caller"
	requestIDKey ctxKey = "request_id"
)

// Handler builds the route table (Go 1.22+ method patterns, no router dep).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.index)
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /metrics", s.metricsHandler)
	mux.HandleFunc("GET /openapi.yaml", s.openAPI)

	mux.Handle("POST /api/v1/auth/token", s.authenticated(http.HandlerFunc(s.issueToken)))
	mux.Handle("POST /api/v1/notifications", s.authenticated(http.HandlerFunc(s.createNotification)))
	mux.Handle("GET /api/v1/notifications", s.authenticated(http.HandlerFunc(s.listNotifications)))
	mux.Handle("GET /api/v1/notifications/{id}", s.authenticated(http.HandlerFunc(s.getNotification)))
	mux.Handle("POST /api/v1/notifications/{id}/retry", s.authenticated(http.HandlerFunc(s.retryNotification)))
	mux.Handle("DELETE /api/v1/notifications/{id}", s.authenticated(http.HandlerFunc(s.cancelNotification)))
	mux.Handle("POST /api/v1/templates", s.authenticated(http.HandlerFunc(s.createTemplate)))
	mux.Handle("GET /api/v1/templates", s.authenticated(http.HandlerFunc(s.listTemplates)))
	mux.Handle("DELETE /api/v1/templates/{id}", s.authenticated(http.HandlerFunc(s.deleteTemplate)))
	mux.Handle("GET /api/v1/stats", s.authenticated(http.HandlerFunc(s.stats)))
	return s.withRequestID(mux)
}

// authenticated accepts X-API-Key or Authorization: Bearer <JWT>, then
// applies the per-caller rate limit.
func (s *Server) authenticated(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, ok := s.keys.CheckAPIKey(r.Header.Get("X-API-Key"))
		if !ok {
			if token, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); found {
				if name, err := s.keys.VerifyJWT(token); err == nil {
					caller, ok = name, true
				}
			}
		}
		if !ok {
			s.metrics.Inc(metrics.AuthFailures)
			writeError(w, http.StatusUnauthorized, "valid X-API-Key or Bearer token required")
			return
		}
		if allowed, retryAfter := s.limiter.Allow(caller); !allowed {
			s.metrics.Inc(metrics.RateLimited)
			seconds := int(retryAfter.Seconds()) + 1
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		s.metrics.Inc(metrics.RequestsTotal)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey, caller)))
	})
}

func (s *Server) withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if !validRequestID(id) {
			id = model.NewID("req")
		}
		w.Header().Set("X-Request-ID", id)
		// API responses carry recipients/bodies: never cache them, never
		// sniff them as another content type, never frame them.
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey, id)))
	})
}

// A caller-supplied request ID is echoed back, so only accept short,
// printable values; anything else is replaced with a generated one.
func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if r < 0x21 || r > 0x7e {
			return false
		}
	}
	return true
}

func callerOf(r *http.Request) string {
	caller, _ := r.Context().Value(callerKey).(string)
	return caller
}

func (s *Server) index(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "NotifyHub", "version": "1.0.0",
		"docs": "/openapi.yaml", "health": "/healthz", "metrics": "/metrics",
	})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "store unavailable")
		return
	}
	if err := s.queue.Ping(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "queue unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) metricsHandler(w http.ResponseWriter, r *http.Request) {
	gauges := map[string]float64{}
	if stats, err := s.store.Stats(r.Context(), ""); err == nil {
		gauges["notifyhub_notifications_pending"] = float64(stats.ByStatus[string(model.StatusPending)])
		gauges["notifyhub_notifications_total"] = float64(stats.Total)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.Render(w, gauges)
}

func (s *Server) openAPI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(api.OpenAPISpec)
}

func (s *Server) issueToken(w http.ResponseWriter, r *http.Request) {
	// API key only: exchanging a JWT for a fresh JWT would let a token
	// renew itself forever and never really expire.
	caller, ok := s.keys.CheckAPIKey(r.Header.Get("X-API-Key"))
	if !ok {
		writeError(w, http.StatusUnauthorized, "X-API-Key required to issue a token")
		return
	}
	token, exp, err := s.keys.IssueJWT(caller)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"token": token, "token_type": "Bearer", "expires_at": exp,
	})
}

type createNotificationRequest struct {
	Channel       model.Channel     `json:"channel"`
	Recipient     string            `json:"recipient"`
	Subject       string            `json:"subject"`
	Body          string            `json:"body"`
	TemplateID    string            `json:"template_id"`
	Variables     map[string]string `json:"variables"`
	Priority      int               `json:"priority"`
	MaxAttempts   int               `json:"max_attempts"`
	ScheduledAt   *time.Time        `json:"scheduled_at"`
	WebhookSecret string            `json:"webhook_secret"`
	Metadata      map[string]string `json:"metadata"`
}

func (s *Server) createNotification(w http.ResponseWriter, r *http.Request) {
	var req createNotificationRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	subject, body := req.Subject, req.Body
	if req.TemplateID != "" {
		tpl, err := s.store.GetTemplate(r.Context(), req.TemplateID, callerOf(r))
		if err != nil {
			writeError(w, http.StatusBadRequest, "template_id not found")
			return
		}
		if subject == "" {
			subject = tpl.Subject
		}
		if body == "" {
			body = tpl.Body
		}
	}
	if len(r.Header.Get("Idempotency-Key")) > 255 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key is too long (max 255 chars)")
		return
	}
	now := time.Now()
	n := &model.Notification{
		ID:             model.NewID("ntf"),
		Owner:          callerOf(r),
		Channel:        req.Channel,
		Recipient:      req.Recipient,
		Subject:        model.Render(subject, req.Variables),
		Body:           model.Render(body, req.Variables),
		Status:         model.StatusPending,
		Priority:       req.Priority,
		Attempts:       []model.Attempt{},
		MaxAttempts:    req.MaxAttempts,
		NextAttemptAt:  now,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		Metadata:       req.Metadata,
		WebhookSecret:  req.WebhookSecret,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if n.MaxAttempts == 0 {
		n.MaxAttempts = 5
	}
	if req.ScheduledAt != nil && req.ScheduledAt.After(now) {
		n.NextAttemptAt = *req.ScheduledAt
	}
	if err := n.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, strings.TrimPrefix(err.Error(), "validation error: "))
		return
	}
	created, err := s.store.CreateNotification(r.Context(), n)
	if errors.Is(err, store.ErrDuplicate) {
		// Safe client retry: return the original, don't send twice.
		writeJSON(w, http.StatusOK, created)
		return
	}
	if err != nil {
		s.log.Error("create notification", "error", err)
		writeError(w, http.StatusInternalServerError, "could not create notification")
		return
	}
	s.metrics.Inc(metrics.CreatedTotal)
	_ = s.queue.Enqueue(r.Context(), created.ID)
	writeJSON(w, http.StatusAccepted, created)
}

func (s *Server) listNotifications(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	// Unknown filter values are a client error, not an empty page that
	// looks like "no notifications" (OpenAPI already promises the enums).
	if status := model.Status(q.Get("status")); status != "" && !status.Valid() {
		writeError(w, http.StatusUnprocessableEntity, "status must be pending, processing, delivered, failed or cancelled")
		return
	}
	if channel := model.Channel(q.Get("channel")); channel != "" && !channel.Valid() {
		writeError(w, http.StatusUnprocessableEntity, "channel must be webhook, email or sms")
		return
	}
	limit := clamp(atoi(q.Get("limit"), 20), 1, 100)
	offset := clamp(atoi(q.Get("offset"), 0), 0, 1_000_000)
	items, total, err := s.store.ListNotifications(r.Context(), store.Filter{
		Owner:   callerOf(r),
		Status:  model.Status(q.Get("status")),
		Channel: model.Channel(q.Get("channel")),
		Limit:   limit,
		Offset:  offset,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not list notifications")
		return
	}
	if items == nil {
		items = []*model.Notification{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data": items, "total": total, "limit": limit, "offset": offset,
	})
}

func (s *Server) getNotification(w http.ResponseWriter, r *http.Request) {
	n, err := s.store.GetNotification(r.Context(), r.PathValue("id"), callerOf(r))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "notification not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not load notification")
		return
	}
	writeJSON(w, http.StatusOK, n)
}

func (s *Server) retryNotification(w http.ResponseWriter, r *http.Request) {
	n, err := s.store.GetNotification(r.Context(), r.PathValue("id"), callerOf(r))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "notification not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not load notification")
		return
	}
	if n.Status != model.StatusFailed && n.Status != model.StatusCancelled {
		writeError(w, http.StatusConflict, "only failed or cancelled notifications can be retried")
		return
	}
	expected := n.Status
	n.Status = model.StatusPending
	n.Attempts = []model.Attempt{}
	n.NextAttemptAt = time.Now()
	if err := s.store.Save(r.Context(), n, expected); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeError(w, http.StatusConflict, "notification changed state, reload and try again")
			return
		}
		writeError(w, http.StatusInternalServerError, "could not retry notification")
		return
	}
	_ = s.queue.Enqueue(r.Context(), n.ID)
	writeJSON(w, http.StatusAccepted, n)
}

func (s *Server) cancelNotification(w http.ResponseWriter, r *http.Request) {
	n, err := s.store.GetNotification(r.Context(), r.PathValue("id"), callerOf(r))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "notification not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not load notification")
		return
	}
	if n.Status != model.StatusPending {
		writeError(w, http.StatusConflict, "only pending notifications can be cancelled")
		return
	}
	n.Status = model.StatusCancelled
	if err := s.store.Save(r.Context(), n, model.StatusPending); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeError(w, http.StatusConflict, "notification is already being delivered")
			return
		}
		writeError(w, http.StatusInternalServerError, "could not cancel notification")
		return
	}
	writeJSON(w, http.StatusOK, n)
}

func (s *Server) createTemplate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name    string `json:"name"`
		Subject string `json:"subject"`
		Body    string `json:"body"`
	}
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	now := time.Now()
	t := &model.Template{ID: model.NewID("tpl"), Owner: callerOf(r), Name: req.Name,
		Subject: req.Subject, Body: req.Body, CreatedAt: now, UpdatedAt: now}
	if err := t.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, strings.TrimPrefix(err.Error(), "validation error: "))
		return
	}
	if err := s.store.CreateTemplate(r.Context(), t); err != nil {
		writeError(w, http.StatusInternalServerError, "could not create template")
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

func (s *Server) listTemplates(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListTemplates(r.Context(), callerOf(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not list templates")
		return
	}
	if items == nil {
		items = []*model.Template{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}

func (s *Server) deleteTemplate(w http.ResponseWriter, r *http.Request) {
	err := s.store.DeleteTemplate(r.Context(), r.PathValue("id"), callerOf(r))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "template not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not delete template")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.Stats(r.Context(), callerOf(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not load stats")
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

// --- small helpers ---

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) error {
	// Real ResponseWriter: MaxBytesReader can then close the connection
	// on an oversized body instead of silently truncating it.
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	// Reject trailing data after the first JSON value ("{} garbage").
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after JSON body")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func atoi(s string, fallback int) int {
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	return fallback
}

func clamp(n, lo, hi int) int {
	if n < lo {
		return lo
	}
	if n > hi {
		return hi
	}
	return n
}
