package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/xSAMRATx/notifyhub/internal/auth"
	"github.com/xSAMRATx/notifyhub/internal/metrics"
	"github.com/xSAMRATx/notifyhub/internal/queue"
	"github.com/xSAMRATx/notifyhub/internal/ratelimit"
	"github.com/xSAMRATx/notifyhub/internal/store"
)

func testServer(t *testing.T, rpm int) http.Handler {
	t.Helper()
	st, _ := store.NewMemory("")
	s := New(st, queue.NewMemory(100),
		auth.New(map[string]string{"app": "test-key", "other": "other-key"}, "jwt-secret", time.Hour),
		ratelimit.New(rpm), metrics.New(),
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	return s.Handler()
}

func request(h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

var apiKey = map[string]string{"X-API-Key": "test-key"}

// Workflow: no key -> 401; health/metrics stay public for probes.
func TestAuthRequired(t *testing.T) {
	h := testServer(t, 600)
	if rec := request(h, "GET", "/api/v1/stats", "", nil); rec.Code != 401 {
		t.Fatalf("want 401, got %d", rec.Code)
	}
	if rec := request(h, "GET", "/healthz", "", nil); rec.Code != 200 {
		t.Fatalf("healthz want 200, got %d", rec.Code)
	}
	if rec := request(h, "GET", "/metrics", "", nil); rec.Code != 200 {
		t.Fatalf("metrics want 200, got %d", rec.Code)
	}
}

// Workflow: create -> 202 pending; same Idempotency-Key -> 200 original;
// invalid recipient -> 422; then list/get/stats reflect it.
func TestCreateNotificationFlow(t *testing.T) {
	h := testServer(t, 600)
	body := `{"channel":"email","recipient":"a@example.com","subject":"Hi","body":"Hello {{name}}","variables":{"name":"Aziz"}}`
	headers := map[string]string{"X-API-Key": "test-key", "Idempotency-Key": "welcome-1"}

	rec := request(h, "POST", "/api/v1/notifications", body, headers)
	if rec.Code != 202 {
		t.Fatalf("want 202, got %d: %s", rec.Code, rec.Body)
	}
	var created map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	if created["body"] != "Hello Aziz" || created["status"] != "pending" {
		t.Fatalf("unexpected created: %v", created)
	}

	rec = request(h, "POST", "/api/v1/notifications", body, headers)
	if rec.Code != 200 {
		t.Fatalf("duplicate want 200, got %d", rec.Code)
	}
	var dup map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &dup)
	if dup["id"] != created["id"] {
		t.Fatal("duplicate must return the original notification")
	}

	bad := `{"channel":"email","recipient":"not-an-email","body":"x"}`
	if rec := request(h, "POST", "/api/v1/notifications", bad, apiKey); rec.Code != 422 {
		t.Fatalf("invalid want 422, got %d", rec.Code)
	}

	rec = request(h, "GET", "/api/v1/notifications?status=pending", "", apiKey)
	var list map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if list["total"].(float64) != 1 {
		t.Fatalf("want total 1, got %v", list)
	}
}

// Workflow: template -> notification renders variables; cancel pending;
// retry only from failed/cancelled.
func TestTemplateCancelRetry(t *testing.T) {
	h := testServer(t, 600)
	rec := request(h, "POST", "/api/v1/templates",
		`{"name":"welcome","subject":"Welcome {{name}}","body":"Hi {{name}}!"}`, apiKey)
	if rec.Code != 201 {
		t.Fatalf("template want 201, got %d: %s", rec.Code, rec.Body)
	}
	var tpl map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &tpl)

	body := `{"channel":"sms","recipient":"+8801712345678","template_id":"` + tpl["id"].(string) + `","variables":{"name":"Aziz"}}`
	rec = request(h, "POST", "/api/v1/notifications", body, apiKey)
	if rec.Code != 202 {
		t.Fatalf("want 202, got %d: %s", rec.Code, rec.Body)
	}
	var n map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &n)
	if n["body"] != "Hi Aziz!" || n["subject"] != "Welcome Aziz" {
		t.Fatalf("template not rendered: %v", n)
	}
	id := n["id"].(string)

	if rec := request(h, "POST", "/api/v1/notifications/"+id+"/retry", "", apiKey); rec.Code != 409 {
		t.Fatalf("retry pending want 409, got %d", rec.Code)
	}
	if rec := request(h, "DELETE", "/api/v1/notifications/"+id, "", apiKey); rec.Code != 200 {
		t.Fatalf("cancel want 200, got %d", rec.Code)
	}
	if rec := request(h, "POST", "/api/v1/notifications/"+id+"/retry", "", apiKey); rec.Code != 202 {
		t.Fatalf("retry cancelled want 202, got %d", rec.Code)
	}
}

// Workflow: API key -> JWT -> JWT works as Bearer; rate limit kicks in.
func TestTokenAndRateLimit(t *testing.T) {
	h := testServer(t, 2)
	rec := request(h, "POST", "/api/v1/auth/token", "", apiKey)
	if rec.Code != 200 {
		t.Fatalf("token want 200, got %d: %s", rec.Code, rec.Body)
	}
	var tok map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &tok)
	bearer := map[string]string{"Authorization": "Bearer " + tok["token"].(string)}
	if rec := request(h, "GET", "/api/v1/stats", "", bearer); rec.Code != 200 {
		t.Fatalf("bearer want 200, got %d", rec.Code)
	}
	// Limit is 2/min for this caller: third authenticated call is 429.
	if rec := request(h, "GET", "/api/v1/stats", "", apiKey); rec.Code != 429 {
		t.Fatalf("want 429, got %d", rec.Code)
	}
}

// Workflow: a second API key cannot see, cancel, or reuse the first
// caller's notifications — and its identical Idempotency-Key creates its
// own notification instead of returning the first caller's.
func TestOwnerIsolationOverHTTP(t *testing.T) {
	h := testServer(t, 600)
	other := map[string]string{"X-API-Key": "other-key", "Idempotency-Key": "welcome-1"}
	body := `{"channel":"email","recipient":"a@example.com","body":"secret body"}`
	headers := map[string]string{"X-API-Key": "test-key", "Idempotency-Key": "welcome-1"}

	rec := request(h, "POST", "/api/v1/notifications", body, headers)
	if rec.Code != 202 {
		t.Fatalf("create want 202, got %d: %s", rec.Code, rec.Body)
	}
	var created map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	id := created["id"].(string)

	if rec := request(h, "GET", "/api/v1/notifications/"+id, "", other); rec.Code != 404 {
		t.Fatalf("cross-owner get want 404, got %d", rec.Code)
	}
	if rec := request(h, "DELETE", "/api/v1/notifications/"+id, "", other); rec.Code != 404 {
		t.Fatalf("cross-owner cancel want 404, got %d", rec.Code)
	}
	rec = request(h, "POST", "/api/v1/notifications", body, other)
	if rec.Code != 202 {
		t.Fatalf("same idempotency key, other owner want 202, got %d: %s", rec.Code, rec.Body)
	}
	var second map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &second)
	if second["id"] == id {
		t.Fatal("other owner must get its own notification, not the original")
	}
}

// Workflow: a JWT cannot mint another JWT (no self-renewal chain), and a
// body with trailing garbage after the JSON value is rejected.
func TestTokenNeedsAPIKeyAndStrictJSON(t *testing.T) {
	h := testServer(t, 600)
	rec := request(h, "POST", "/api/v1/auth/token", "", apiKey)
	var tok map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &tok)
	bearer := map[string]string{"Authorization": "Bearer " + tok["token"].(string)}
	if rec := request(h, "POST", "/api/v1/auth/token", "", bearer); rec.Code != 401 {
		t.Fatalf("JWT-for-JWT exchange want 401, got %d", rec.Code)
	}
	bad := `{"channel":"email","recipient":"a@example.com","body":"x"} garbage`
	if rec := request(h, "POST", "/api/v1/notifications", bad, apiKey); rec.Code != 400 {
		t.Fatalf("trailing JSON garbage want 400, got %d", rec.Code)
	}
}

// Workflow: an unknown status/channel filter is a 422, not an empty page.
func TestListFilterValidation(t *testing.T) {
	h := testServer(t, 600)
	if rec := request(h, "GET", "/api/v1/notifications?status=bogus", "", apiKey); rec.Code != 422 {
		t.Fatalf("bogus status: want 422, got %d", rec.Code)
	}
	if rec := request(h, "GET", "/api/v1/notifications?channel=push", "", apiKey); rec.Code != 422 {
		t.Fatalf("bogus channel: want 422, got %d", rec.Code)
	}
	if rec := request(h, "GET", "/api/v1/notifications?status=pending&channel=email", "", apiKey); rec.Code != 200 {
		t.Fatalf("valid filters: want 200, got %d", rec.Code)
	}
}
