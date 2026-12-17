package users

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/metabrainz/synapse/internal/store"
)

// ErrDeleted reports a user id MetaBrainz has deleted. It is never written again.
var ErrDeleted = errors.New("user deleted")

type User struct {
	ID        string    `json:"id"`
	Username  string    `json:"username"`
	CreatedAt time.Time `json:"created_at"`
}

type Repo struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

func (r *Repo) Upsert(ctx context.Context, id, username string) error {
	return Upsert(ctx, r.pool, id, username)
}

// Upsert stores the user's current username, or returns ErrDeleted.
func Upsert(ctx context.Context, q store.Querier, id, username string) error {
	var deleted bool
	err := q.QueryRow(ctx,
		`WITH gone AS (SELECT 1 FROM deleted_users WHERE id = $1),
		 upsert AS (
		     INSERT INTO users (id, username) SELECT $1::text, $2::text WHERE NOT EXISTS (SELECT 1 FROM gone)
		     ON CONFLICT (id) DO UPDATE SET username = EXCLUDED.username
		     WHERE users.username IS DISTINCT FROM EXCLUDED.username)
		 SELECT EXISTS (SELECT 1 FROM gone)`,
		id, username,
	).Scan(&deleted)
	if err != nil {
		return err
	}
	if deleted {
		return ErrDeleted
	}
	return nil
}

// Ensure inserts the user, filling in an empty username but never replacing a
// real one: rows can be created by an email update before the name is known.
// A deleted user is left absent.
func Ensure(ctx context.Context, q store.Querier, id, username string) error {
	_, err := EnsureBatch(ctx, q, []string{id}, []string{username})
	return err
}

// EnsureBatch is Ensure for many users in one statement and returns the rows
// written. ids must be unique.
func EnsureBatch(ctx context.Context, q store.Querier, ids, usernames []string) (int64, error) {
	tag, err := q.Exec(ctx,
		`INSERT INTO users (id, username)
		 SELECT u.id, u.username FROM unnest($1::text[], $2::text[]) AS u(id, username)
		 WHERE NOT EXISTS (SELECT 1 FROM deleted_users WHERE deleted_users.id = u.id)
		 ON CONFLICT (id) DO UPDATE SET username = EXCLUDED.username
		 WHERE users.username = '' AND EXCLUDED.username <> ''`,
		ids, usernames,
	)
	return tag.RowsAffected(), err
}

// Delete removes the user and records the id in deleted_users.
func Delete(ctx context.Context, q store.Querier, id string) error {
	_, err := q.Exec(ctx,
		`WITH gone AS (INSERT INTO deleted_users (id) VALUES ($1) ON CONFLICT DO NOTHING)
		 DELETE FROM users WHERE id = $1`,
		id,
	)
	return err
}
