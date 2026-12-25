//go:build integration

package e2e_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/metabrainz/synapse/internal/api"
	"github.com/metabrainz/synapse/internal/store"
	"github.com/metabrainz/synapse/internal/store/users"
)

const mbWebhookSecret = "mb-webhook-secret"

// Each subtest uses its own user ids, so any one of them can run alone.
func TestMetaBrainzWebhook(t *testing.T) {
	e := setup(t, func(c *api.Config, _ *store.Redis) { c.MetaBrainzWebhookSecret = mbWebhookSecret })

	sendSigned := func(t *testing.T, event string, payload map[string]any, secret string) int {
		t.Helper()
		body, _ := json.Marshal(payload)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		req, _ := http.NewRequestWithContext(e.ctx, http.MethodPost, e.server.URL+"/internal/metabrainz/webhook", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		req.Header.Set("X-MetaBrainz-Event", event)
		req.Header.Set("X-MetaBrainz-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("post webhook: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	send := func(t *testing.T, event string, payload map[string]any) {
		t.Helper()
		if s := sendSigned(t, event, payload, mbWebhookSecret); s != http.StatusNoContent {
			t.Fatalf("%s: want 204, got %d", event, s)
		}
	}
	emailUpdate := func(userID int, email, at string) map[string]any {
		return map[string]any{"user_id": userID, "old": map[string]any{"email": nil}, "new": map[string]any{"email": email}, "updated_at": at}
	}
	rename := func(userID int, newName string) map[string]any {
		return map[string]any{"user_id": userID, "old": map[string]any{"name": "ignored"}, "new": map[string]any{"name": newName}}
	}
	created := func(userID int, name string) map[string]any {
		return map[string]any{"user_id": userID, "name": name, "member_since": "2026-12-16T10:00:00+00:00"}
	}
	exec := func(t *testing.T, sql string, args ...any) {
		t.Helper()
		if _, err := e.pool.Exec(e.ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	addEmailChannel := func(t *testing.T, userID, to, verifiedAt string) {
		t.Helper()
		exec(t, `INSERT INTO users (id, username) VALUES ($1, 'alice')`, userID)
		exec(t, `INSERT INTO user_channels (user_id, channel_type, config)
		         VALUES ($1, 'email', jsonb_build_object('to', $2::text, 'email_verified_at', $3::text))`, userID, to, verifiedAt)
	}
	channel := func(t *testing.T, userID string) (to, verifiedAt string) {
		t.Helper()
		err := e.pool.QueryRow(e.ctx,
			`SELECT config->>'to', config->>'email_verified_at' FROM user_channels WHERE user_id = $1 AND channel_type = 'email'`,
			userID).Scan(&to, &verifiedAt)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("read user_channels: %v", err)
		}
		return to, verifiedAt
	}
	count := func(t *testing.T, sql, userID string) (n int) {
		t.Helper()
		if err := e.pool.QueryRow(e.ctx, sql, userID).Scan(&n); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return n
	}
	username := func(t *testing.T, userID string) (name string) {
		t.Helper()
		if err := e.pool.QueryRow(e.ctx, `SELECT username FROM users WHERE id = $1`, userID).Scan(&name); err != nil {
			t.Fatalf("read users: %v", err)
		}
		return name
	}
	t.Run("a bad signature is rejected", func(t *testing.T) {
		addEmailChannel(t, "101", "a@example.org", "2026-12-16T10:00:00Z")
		if s := sendSigned(t, "user.updated", emailUpdate(101, "x@example.org", "2026-12-17T10:00:00+00:00"), "wrong"); s != http.StatusUnauthorized {
			t.Fatalf("want 401, got %d", s)
		}
		if to, _ := channel(t, "101"); to != "a@example.org" {
			t.Fatalf("got %q", to)
		}
	})

	t.Run("an older update writes nothing", func(t *testing.T) {
		addEmailChannel(t, "102", "a@example.org", "2026-12-16T10:00:00.000001Z")
		// 11:00+01:00 is 10:00Z, a microsecond before the stored time.
		send(t, "user.updated", emailUpdate(102, "old@example.org", "2026-12-16T11:00:00+01:00"))
		if to, at := channel(t, "102"); to != "a@example.org" || at != "2026-12-16T10:00:00.000001Z" {
			t.Fatalf("got %q at %q", to, at)
		}
	})

	t.Run("an identical replay writes nothing", func(t *testing.T) {
		send(t, "user.updated", emailUpdate(103, "c@example.org", "2026-12-16T10:00:00+00:00"))
		send(t, "user.updated", emailUpdate(103, "c@example.org", "2026-12-16T10:00:00+00:00"))
		if to, at := channel(t, "103"); to != "c@example.org" || at != "2026-12-16T10:00:00Z" {
			t.Fatalf("got %q at %q", to, at)
		}
	})

	t.Run("a newer update is applied and stored in UTC", func(t *testing.T) {
		addEmailChannel(t, "104", "a@example.org", "2026-12-16T10:00:00Z")
		send(t, "user.updated", emailUpdate(104, "b@example.org", "2026-12-16T13:00:00+01:00"))
		if to, at := channel(t, "104"); to != "b@example.org" || at != "2026-12-16T12:00:00Z" {
			t.Fatalf("got %q at %q", to, at)
		}
	})

	t.Run("a rename is applied and leaves the email channel alone", func(t *testing.T) {
		addEmailChannel(t, "105", "a@example.org", "2026-12-16T10:00:00Z")
		send(t, "user.updated", rename(105, "bob"))
		if got := username(t, "105"); got != "bob" {
			t.Fatalf("got %q", got)
		}
		if to, at := channel(t, "105"); to != "a@example.org" || at != "2026-12-16T10:00:00Z" {
			t.Fatalf("the email channel changed: %q at %q", to, at)
		}
	})

	t.Run("a rename for an unknown user creates them", func(t *testing.T) {
		send(t, "user.updated", rename(107, "erin"))
		if got := username(t, "107"); got != "erin" {
			t.Fatalf("got %q", got)
		}
	})

	t.Run("user.created inserts the user and never overwrites a name", func(t *testing.T) {
		send(t, "user.created", created(110, "dora"))
		send(t, "user.created", created(110, "dora"))
		if got := username(t, "110"); got != "dora" {
			t.Fatalf("got %q", got)
		}
		send(t, "user.updated", rename(110, "dora2"))
		send(t, "user.created", created(110, "dora"))
		if got := username(t, "110"); got != "dora2" {
			t.Fatalf("a late user.created undid the rename: got %q", got)
		}
	})

	t.Run("an email update that beats user.created creates the user and channel", func(t *testing.T) {
		send(t, "user.updated", emailUpdate(111, "c@example.org", "2026-12-16T10:00:00+00:00"))
		if to, at := channel(t, "111"); to != "c@example.org" || at != "2026-12-16T10:00:00Z" {
			t.Fatalf("got %q at %q", to, at)
		}
		if got := username(t, "111"); got != "" {
			t.Fatalf("got %q", got)
		}
		send(t, "user.created", created(111, "carl"))
		if got := username(t, "111"); got != "carl" {
			t.Fatalf("got %q", got)
		}
	})

	t.Run("an email update for a known user adds the channel and keeps the name", func(t *testing.T) {
		exec(t, `INSERT INTO users (id, username) VALUES ('112', 'bea')`)
		send(t, "user.updated", emailUpdate(112, "d@example.org", "2026-12-16T10:00:00+00:00"))
		if to, _ := channel(t, "112"); to != "d@example.org" {
			t.Fatalf("got %q", to)
		}
		if got := username(t, "112"); got != "bea" {
			t.Fatalf("got %q", got)
		}
	})

	t.Run("a user has at most one email channel", func(t *testing.T) {
		addEmailChannel(t, "114", "a@example.org", "2026-12-16T10:00:00Z")
		_, err := e.pool.Exec(e.ctx, `INSERT INTO user_channels (user_id, channel_type, config) VALUES ('114', 'email', '{"to": "second@example.org"}')`)
		if !store.IsUniqueViolation(err) {
			t.Fatalf("want a unique violation, got %v", err)
		}
	})

	t.Run("user.deleted removes the user and everything tied to them", func(t *testing.T) {
		addEmailChannel(t, "115", "a@example.org", "2026-12-16T10:00:00Z")
		exec(t, `INSERT INTO users (id) VALUES ('116')`)
		var eventID int64
		if err := e.pool.QueryRow(e.ctx,
			`INSERT INTO events (tenant_id, event_type) VALUES ('listenbrainz', 'notification') RETURNING id`,
		).Scan(&eventID); err != nil {
			t.Fatalf("insert event: %v", err)
		}
		for _, id := range []string{"115", "116"} {
			exec(t, `INSERT INTO notifications (event_id, user_id, tenant_id, expires_at) VALUES ($1, $2, 'listenbrainz', now() + interval '1 day')`, eventID, id)
		}
		exec(t, `INSERT INTO user_tenant_channel_mapping (user_id, tenant_id, channel_type, user_channel_id)
		         SELECT user_id, 'listenbrainz', 'email', id FROM user_channels WHERE user_id = '115'`)
		exec(t, `INSERT INTO user_event_subscriptions (user_id, tenant_id, event_type, channel_type) VALUES ('115', 'listenbrainz', 'notification', 'email')`)
		exec(t, `INSERT INTO user_preferences (user_id, cross_tenant_notifications) VALUES ('115', true)`)

		send(t, "user.deleted", map[string]any{"user_id": 115, "reason": "User requested account deletion"})
		for _, table := range []string{"users WHERE id", "user_channels WHERE user_id", "user_tenant_channel_mapping WHERE user_id",
			"user_event_subscriptions WHERE user_id", "user_preferences WHERE user_id", "notifications WHERE user_id"} {
			if n := count(t, `SELECT count(*) FROM `+table+` = $1`, "115"); n != 0 {
				t.Errorf("%s = '115': %d rows left", table, n)
			}
		}
		if n := count(t, `SELECT count(*) FROM notifications WHERE user_id = $1`, "116"); n != 1 {
			t.Fatalf("another user's notification was deleted")
		}
		send(t, "user.deleted", map[string]any{"user_id": 115})
	})

	t.Run("a deleted user stays deleted", func(t *testing.T) {
		addEmailChannel(t, "117", "a@example.org", "2026-12-16T10:00:00Z")
		send(t, "user.deleted", map[string]any{"user_id": 117})

		send(t, "user.created", created(117, "zed"))
		send(t, "user.updated", emailUpdate(117, "z@example.org", "2026-12-17T10:00:00+00:00"))
		send(t, "user.updated", rename(117, "zed2"))
		if err := users.New(e.pool).Upsert(e.ctx, "117", "zed"); !errors.Is(err, users.ErrDeleted) {
			t.Fatalf("login upsert: want ErrDeleted, got %v", err)
		}
		if n := count(t, `SELECT count(*) FROM users WHERE id = $1`, "117"); n != 0 {
			t.Fatal("the user was recreated")
		}
		if n := count(t, `SELECT count(*) FROM user_channels WHERE user_id = $1`, "117"); n != 0 {
			t.Fatal("a channel was recreated")
		}
	})

	t.Run("a user can't delete their email channel", func(t *testing.T) {
		addEmailChannel(t, "120", "a@example.org", "2026-12-16T10:00:00Z")
		hookID := e.setupWebhookChannel(testTenantID, "120", "recording_pin", "https://example.com/hook")
		e.stub.grant("tok-120", "120")
		var emailID int64
		if err := e.pool.QueryRow(e.ctx, `SELECT id FROM user_channels WHERE user_id = '120' AND channel_type = 'email'`).Scan(&emailID); err != nil {
			t.Fatalf("read channel id: %v", err)
		}

		resp := e.userDo("DELETE", fmt.Sprintf("/v1/me/channels/%d", emailID), nil, "tok-120")
		var body struct{ Detail string }
		decodeJSON(t, resp, &body)
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(body.Detail, "comes from your MetaBrainz account") {
			t.Fatalf("got %d %q", resp.StatusCode, body.Detail)
		}
		if to, _ := channel(t, "120"); to != "a@example.org" {
			t.Fatal("the email channel was deleted")
		}

		resp = e.userDo("DELETE", fmt.Sprintf("/v1/me/channels/%d", hookID), nil, "tok-120")
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("deleting a webhook channel: got %d", resp.StatusCode)
		}
	})
}

func TestMetaBrainzWebhookOffWithoutSecret(t *testing.T) {
	e := setup(t)
	resp := e.do("POST", "/internal/metabrainz/webhook", map[string]any{"user_id": 1}, map[string]string{"X-MetaBrainz-Event": "user.deleted"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("want the route unregistered, got %d", resp.StatusCode)
	}
}
