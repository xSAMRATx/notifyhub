package auth

import (
	"strings"
	"testing"
	"time"
)

// Workflow: API key -> name, then name -> JWT -> name. A tampered or
// expired token must never authenticate.
func TestAPIKeyAndJWT(t *testing.T) {
	k := New(map[string]string{"laravel-app": "secret-key-1"}, "jwt-secret", time.Hour)

	if name, ok := k.CheckAPIKey("secret-key-1"); !ok || name != "laravel-app" {
		t.Fatalf("valid key rejected: %q %v", name, ok)
	}
	if _, ok := k.CheckAPIKey("wrong"); ok {
		t.Fatal("wrong key accepted")
	}
	if _, ok := k.CheckAPIKey(""); ok {
		t.Fatal("empty key accepted")
	}

	token, _, err := k.IssueJWT("laravel-app")
	if err != nil {
		t.Fatal(err)
	}
	if name, err := k.VerifyJWT(token); err != nil || name != "laravel-app" {
		t.Fatalf("valid JWT rejected: %q %v", name, err)
	}
	tampered := token[:len(token)-2] + "xx"
	if _, err := k.VerifyJWT(tampered); err == nil {
		t.Fatal("tampered JWT accepted")
	}
	if _, err := k.VerifyJWT("not.a.token"); err == nil {
		t.Fatal("garbage JWT accepted")
	}

	expired := New(map[string]string{}, "jwt-secret", -time.Hour)
	old, _, _ := expired.IssueJWT("laravel-app")
	if _, err := k.VerifyJWT(old); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired JWT: got %v", err)
	}
}
