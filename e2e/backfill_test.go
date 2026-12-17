//go:build integration

package e2e_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/metabrainz/synapse/internal/accounts"
)

func TestEmailsConfirmedBatch(t *testing.T) {
	e := setup(t)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := e.pool.Exec(e.ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`INSERT INTO users (id, username) VALUES ('202', ''), ('203', 'keep')`)
	exec(`INSERT INTO user_channels (user_id, channel_type, config) VALUES
	      ('202', 'email', '{"to": "old@example.org", "email_verified_at": "2026-01-01T00:00:00Z"}'),
	      ('203', 'email', '{"to": "new@example.org", "email_verified_at": "2026-06-01T00:00:00Z"}')`)
	exec(`INSERT INTO deleted_users (id) VALUES ('204')`)

	// PgBouncer mode sends the arrays over the simple protocol.
	cfg := e.pool.Config().Copy()
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	simple, err := pgxpool.NewWithConfig(e.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer simple.Close()

	at := time.Date(2026, 3, 1, 12, 0, 0, 0, time.FixedZone("", 3600))
	batch := []accounts.ConfirmedEmail{
		{UserID: "201", Username: "ann", Email: "ann@example.org", ConfirmedAt: at},
		{UserID: "202", Username: "bo", Email: "bo@example.org", ConfirmedAt: at},
		{UserID: "203", Username: "other", Email: "older@example.org", ConfirmedAt: at},
		{UserID: "204", Username: "gone", Email: "gone@example.org", ConfirmedAt: at},
		{UserID: "205", Username: "", Email: "eve@example.org", ConfirmedAt: at},
	}
	a := accounts.New(simple)
	u, c, err := a.EmailsConfirmed(e.ctx, batch)
	if err != nil || u != 3 || c != 3 {
		t.Fatalf("first run: %d users, %d channels, %v; want 3, 3", u, c, err)
	}
	if u, c, err := a.EmailsConfirmed(e.ctx, batch); err != nil || u != 0 || c != 0 {
		t.Fatalf("rerun: %d users, %d channels, %v; want 0, 0", u, c, err)
	}

	rows, _ := e.pool.Query(e.ctx,
		`SELECT u.id || ' ' || u.username || ' ' || coalesce(c.config->>'to', '-') || ' ' || coalesce(c.config->>'email_verified_at', '-')
		 FROM users u LEFT JOIN user_channels c ON c.user_id = u.id AND c.channel_type = 'email' ORDER BY u.id`)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"201 ann ann@example.org 2026-03-01T11:00:00Z",
		"202 bo bo@example.org 2026-03-01T11:00:00Z",
		"203 keep new@example.org 2026-06-01T00:00:00Z",
		"205  eve@example.org 2026-03-01T11:00:00Z",
	}
	if len(got) != len(want) {
		t.Fatalf("got %q", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

func TestBackfill(t *testing.T) {
	e := setup(t)
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO deleted_users (id) VALUES ('4')`); err != nil {
		t.Fatal(err)
	}

	// A temporary "user" table stands in for the MetaBrainz database; it lives
	// only on this transaction's connection.
	source, err := e.pool.Begin(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Rollback(e.ctx)
	if _, err := source.Exec(e.ctx, `
		CREATE TEMP TABLE "user" (id int PRIMARY KEY, name text NOT NULL, email text,
		                          email_confirmed_at timestamptz, deleted bool NOT NULL DEFAULT false);
		INSERT INTO "user" (id, name, email, email_confirmed_at, deleted) VALUES
		    (1, 'a', 'a@example.org', '2026-01-01Z', false),
		    (2, 'b', 'b@example.org', '2026-01-01Z', true),
		    (3, 'c', NULL, NULL, false),
		    (4, 'd', 'd@example.org', '2026-01-01Z', false),
		    (5, 'e', 'not-an-address', '2026-01-01Z', false),
		    (6, 'f', 'f@example.org', '2026-01-01Z', false),
		    (7, 'g', 'g@example.org', '2026-01-01Z', false)`); err != nil {
		t.Fatal(err)
	}

	a := accounts.New(e.pool)
	stats, err := a.Backfill(e.ctx, source, 2)
	want := accounts.BackfillStats{Read: 5, Invalid: 1, Users: 3, Channels: 3}
	if err != nil || stats != want {
		t.Fatalf("got %+v, %v; want %+v", stats, err, want)
	}
	stats, err = a.Backfill(e.ctx, source, 2)
	want.Users, want.Channels = 0, 0
	if err != nil || stats != want {
		t.Fatalf("rerun: got %+v, %v; want %+v", stats, err, want)
	}

	var ids []string
	rows, _ := e.pool.Query(e.ctx, `SELECT user_id FROM user_channels WHERE channel_type = 'email' ORDER BY user_id`)
	if ids, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 || ids[0] != "1" || ids[1] != "6" || ids[2] != "7" {
		t.Fatalf("got channels for %q", ids)
	}
}
