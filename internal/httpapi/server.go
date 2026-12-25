// Package httpapi exposes the REST API. Handlers stay thin: parse,
// validate, call store/queue, respond. Delivery logic lives in worker.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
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

const callerKey ctxKey = "caller"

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
			s.metrics.Inc("notifyhub_auth_failures_total")
			writeError(w, http.StatusUnauthorized, "valid X-API-Key or Bearer token required")
			return
		}
		if !s.limiter.Allow(caller) {
			s.metrics.Inc("notifyhub_rate_limited_total")
			w.Header().Set("Retry-After", "60")
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		s.metrics.Inc("notifyhub_requests_total")
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey, caller)))
	})
}

func (s *Server) withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = model.NewID("req")
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r)
	})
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
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) metricsHandler(w http.ResponseWriter, r *http.Request) {
	gauges := map[string]float64{}
	if stats, err := s.store.Stats(r.Context()); err == nil {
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
	caller, _ := r.Context().Value(callerKey).(string)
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
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	subject, body := req.Subject, req.Body
	if req.TemplateID != "" {
		tpl, err := s.store.GetTemplate(r.Context(), req.TemplateID)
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
	now := time.Now()
	n := &model.Notification{
		ID:             model.NewID("ntf"),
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
	s.metrics.Inc("notifyhub_created_total")
	_ = s.queue.Enqueue(r.Context(), created.ID)
	writeJSON(w, http.StatusAccepted, created)
}

func (s *Server) listNotifications(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := clamp(atoi(q.Get("limit"), 20), 1, 100)
	offset := clamp(atoi(q.Get("offset"), 0), 0, 1_000_000)
	items, total, err := s.store.ListNotifications(r.Context(), store.Filter{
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
	n, err := s.store.GetNotification(r.Context(), r.PathValue("id"))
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
	n, err := s.store.GetNotification(r.Context(), r.PathValue("id"))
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
	n.Status = model.StatusPending
	n.Attempts = []model.Attempt{}
	n.NextAttemptAt = time.Now()
	if err := s.store.Save(r.Context(), n); err != nil {
		writeError(w, http.StatusInternalServerError, "could not retry notification")
		return
	}
	_ = s.queue.Enqueue(r.Context(), n.ID)
	writeJSON(w, http.StatusAccepted, n)
}

func (s *Server) cancelNotification(w http.ResponseWriter, r *http.Request) {
	n, err := s.store.GetNotification(r.Context(), r.PathValue("id"))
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
	if err := s.store.Save(r.Context(), n); err != nil {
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
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	now := time.Now()
	t := &model.Template{ID: model.NewID("tpl"), Name: req.Name,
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
	items, err := s.store.ListTemplates(r.Context())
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
	err := s.store.DeleteTemplate(r.Context(), r.PathValue("id"))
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
	stats, err := s.store.Stats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not load stats")
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

// --- small helpers ---

func decodeJSON(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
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

// ClientIP is kept for future per-IP limits/logging behind proxies.
func ClientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
