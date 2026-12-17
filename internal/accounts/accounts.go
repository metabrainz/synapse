package accounts

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/metabrainz/synapse/internal/store"
	"github.com/metabrainz/synapse/internal/store/notifications"
	"github.com/metabrainz/synapse/internal/store/userchannels"
	"github.com/metabrainz/synapse/internal/store/users"
)

type Accounts struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Accounts { return &Accounts{pool: pool} }

// Created never replaces a username, so a late user.created can't undo a rename.
func (a *Accounts) Created(ctx context.Context, userID, username string) error {
	return users.Ensure(ctx, a.pool, userID, username)
}

// ConfirmedEmail is a user's confirmed address. Username may be empty.
type ConfirmedEmail struct {
	UserID, Username, Email string
	ConfirmedAt             time.Time
}

// EmailConfirmed creates the user too: sign-up sends the creation and the email
// back to back and either may arrive first. username may be empty.
func (a *Accounts) EmailConfirmed(ctx context.Context, userID, username, email string, confirmedAt time.Time) error {
	_, _, err := a.EmailsConfirmed(ctx, []ConfirmedEmail{{userID, username, email, confirmedAt}})
	return err
}

// EmailsConfirmed is EmailConfirmed for many users in one transaction, so the
// subscription cache is rebuilt once for the lot. User ids must be unique. It
// returns the users and email channels written.
func (a *Accounts) EmailsConfirmed(ctx context.Context, batch []ConfirmedEmail) (usersWritten, channelsWritten int64, err error) {
	ids := make([]string, len(batch))
	names := make([]string, len(batch))
	emails := make([]string, len(batch))
	ats := make([]time.Time, len(batch))
	for i, c := range batch {
		ids[i], names[i], emails[i], ats[i] = c.UserID, c.Username, c.Email, c.ConfirmedAt
	}
	err = store.WithTx(ctx, a.pool, func(q store.Querier) error {
		if usersWritten, err = users.EnsureBatch(ctx, q, ids, names); err != nil {
			return err
		}
		channelsWritten, err = userchannels.UpsertEmailBatch(ctx, q, ids, emails, ats)
		return err
	})
	return usersWritten, channelsWritten, err
}

// Renamed creates the user if needed. A deleted user stays deleted.
func (a *Accounts) Renamed(ctx context.Context, userID, username string) error {
	if err := users.Upsert(ctx, a.pool, userID, username); err != nil && !errors.Is(err, users.ErrDeleted) {
		return err
	}
	return nil
}

// Deleted erases the user; channels, mappings, subscriptions and preferences
// go with them by cascade. Their deliveries are kept as delivery history.
func (a *Accounts) Deleted(ctx context.Context, userID string) error {
	return store.WithTx(ctx, a.pool, func(q store.Querier) error {
		if err := notifications.DeleteByUser(ctx, q, userID); err != nil {
			return err
		}
		return users.Delete(ctx, q, userID)
	})
}
