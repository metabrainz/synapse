package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Body and signature produced the way metabrainz.org signs a delivery:
// json.dumps(payload, ensure_ascii=False, separators=(",", ":")) and hmac sha256.
const (
	mbBody = `{"user_id":42,"old":{"email":null},"new":{"email":"ünï@example.org"},"updated_at":"2026-12-16T10:00:00.123456+00:00"}`
	mbSig  = "sha256=a4c6df370a9df71c63499c3edd528c4422b8a46044240f0bca11a92b57b72dc3"
)

func TestValidSignature(t *testing.T) {
	secret := []byte("s3cret")
	cases := map[string]struct {
		body, header string
		want         bool
	}{
		"metabrainz signature": {mbBody, mbSig, true},
		"other secret":         {mbBody, "sha256=" + strings.Repeat("0", 64), false},
		"body changed":         {strings.Replace(mbBody, "42", "43", 1), mbSig, false},
		"no prefix":            {mbBody, strings.TrimPrefix(mbSig, "sha256="), false},
		"not hex":              {mbBody, "sha256=zz", false},
		"missing":              {mbBody, "", false},
	}
	for name, c := range cases {
		if got := validSignature(secret, []byte(c.body), c.header); got != c.want {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
}

// Requests answered before the store is reached; accounts is nil, so a request
// that got that far would panic.
func TestMetaBrainzWebhookRejects(t *testing.T) {
	h := &metabrainzWebhook{secret: []byte("s3cret")}
	cases := map[string]struct {
		event, body, sig string
		want             int
		wantErr          string
	}{
		"bad signature":        {"user.updated", mbBody, "sha256=" + strings.Repeat("0", 64), http.StatusUnauthorized, "invalid signature"},
		"unsigned":             {"user.updated", mbBody, "", http.StatusUnauthorized, "invalid signature"},
		"unknown event":        {"user.renamed", mbBody, mbSig, http.StatusNoContent, ""},
		"unknown event shape":  {"user.renamed", `{"user_id":"x"}`, "", http.StatusNoContent, ""},
		"empty new name":       {"user.updated", `{"user_id":42,"old":{"name":"a"},"new":{"name":""},"updated_at":"2026-12-16T10:00:00+00:00"}`, "", http.StatusBadRequest, "new.name must be a non-empty string"},
		"bad email, good name": {"user.updated", `{"user_id":42,"old":{"name":"a"},"new":{"name":"b","email":""},"updated_at":"2026-12-16T10:00:00+00:00"}`, "", http.StatusBadRequest, "new.email must be an email address"},
		"email without @":      {"user.updated", `{"user_id":42,"new":{"email":"example.org"},"updated_at":"2026-12-16T10:00:00+00:00"}`, "", http.StatusBadRequest, "new.email must be an email address"},
		"no updated_at":        {"user.updated", `{"user_id":42,"new":{"email":"a@example.org"}}`, "", http.StatusBadRequest, "updated_at is required with an email change"},
		"naive updated_at":     {"user.updated", `{"user_id":42,"new":{"email":"a@example.org"},"updated_at":"2026-12-16T10:00:00"}`, "", http.StatusBadRequest, "invalid JSON payload"},
		"created without name": {"user.created", `{"user_id":42,"name":"","member_since":"2026-12-16T10:00:00+00:00"}`, "", http.StatusBadRequest, "name must be a non-empty string"},
		"zero user":            {"user.deleted", `{"user_id":0}`, "", http.StatusBadRequest, "user_id must be a positive integer"},
		"string user":          {"user.deleted", `{"user_id":"42"}`, "", http.StatusBadRequest, "invalid JSON payload"},
	}
	for name, c := range cases {
		sig := c.sig
		if sig == "" && c.want != http.StatusUnauthorized {
			sig = sign("s3cret", c.body)
		}
		rec := post(h, c.event, c.body, sig)
		if rec.Code != c.want {
			t.Errorf("%s: got %d, want %d", name, rec.Code, c.want)
			continue
		}
		var got struct{ Error string }
		if c.wantErr != "" {
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Errorf("%s: decode %q: %v", name, rec.Body.String(), err)
			}
		}
		if got.Error != c.wantErr {
			t.Errorf("%s: got error %q, want %q", name, got.Error, c.wantErr)
		}
	}
}

func post(h *metabrainzWebhook, event, body, sig string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/internal/metabrainz/webhook", strings.NewReader(body))
	req.Header.Set("X-MetaBrainz-Event", event)
	req.Header.Set("X-MetaBrainz-Delivery", "7")
	req.Header.Set("X-MetaBrainz-Signature-256", sig)
	rec := httptest.NewRecorder()
	h.handle(rec, req)
	return rec
}

func sign(secret, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
