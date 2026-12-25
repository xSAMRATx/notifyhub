// Package auth provides API-key checking and short-lived JWTs.
// API keys are stored only as SHA-256 hashes and compared in constant time.
// JWT is HS256 implemented with the standard library — no dependency needed.
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type Keys struct {
	hashes map[string][32]byte // name -> sha256(key)
	secret []byte
	ttl    time.Duration
}

func New(keys map[string]string, jwtSecret string, ttl time.Duration) *Keys {
	k := &Keys{hashes: map[string][32]byte{}, secret: []byte(jwtSecret), ttl: ttl}
	for name, key := range keys {
		k.hashes[name] = sha256.Sum256([]byte(key))
	}
	return k
}

// CheckAPIKey returns the key's name when the presented key is valid.
func (k *Keys) CheckAPIKey(presented string) (string, bool) {
	if presented == "" || len(presented) > 1024 {
		return "", false
	}
	h := sha256.Sum256([]byte(presented))
	// Compare against every key without returning early, so timing does not
	// reveal which (or how many) keys exist.
	matched := ""
	for name, want := range k.hashes {
		if subtle.ConstantTimeCompare(h[:], want[:]) == 1 {
			matched = name
		}
	}
	return matched, matched != ""
}

type claims struct {
	Subject   string `json:"sub"`
	IssuedAt  int64  `json:"iat"`
	ExpiresAt int64  `json:"exp"`
}

var ErrInvalidToken = errors.New("invalid token")

// IssueJWT mints a token for an already-authenticated API-key name.
func (k *Keys) IssueJWT(name string) (string, time.Time, error) {
	if len(k.secret) == 0 {
		return "", time.Time{}, errors.New("JWT_SECRET is not configured")
	}
	now := time.Now()
	exp := now.Add(k.ttl)
	header := b64([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payload, err := json.Marshal(claims{Subject: name, IssuedAt: now.Unix(), ExpiresAt: exp.Unix()})
	if err != nil {
		return "", time.Time{}, err
	}
	signing := header + "." + b64(payload)
	return signing + "." + b64(k.sign(signing)), exp, nil
}

// VerifyJWT returns the subject (API-key name) of a valid, unexpired token.
func (k *Keys) VerifyJWT(token string) (string, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || len(k.secret) == 0 || len(token) > 8192 {
		return "", ErrInvalidToken
	}
	// Pin the algorithm: never trust a header that asks for anything else.
	header, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil || string(header) != `{"alg":"HS256","typ":"JWT"}` {
		return "", ErrInvalidToken
	}
	signing := parts[0] + "." + parts[1]
	got, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !hmac.Equal(got, k.sign(signing)) {
		return "", ErrInvalidToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", ErrInvalidToken
	}
	var c claims
	if err := json.Unmarshal(raw, &c); err != nil || c.Subject == "" {
		return "", ErrInvalidToken
	}
	if time.Now().Unix() >= c.ExpiresAt {
		return "", fmt.Errorf("%w: expired", ErrInvalidToken)
	}
	// The subject must still be a configured API key, so removing/rotating a
	// key revokes its outstanding JWTs instead of letting them live to expiry.
	if _, ok := k.hashes[c.Subject]; !ok {
		return "", ErrInvalidToken
	}
	return c.Subject, nil
}

func (k *Keys) sign(s string) []byte {
	m := hmac.New(sha256.New, k.secret)
	m.Write([]byte(s))
	return m.Sum(nil)
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
