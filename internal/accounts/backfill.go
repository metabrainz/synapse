package accounts

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/metabrainz/synapse/internal/adapter/email"
	"github.com/metabrainz/synapse/internal/store"
)

type BackfillStats struct {
	Read, Invalid, Users, Channels int64
}

type metabrainzUser struct {
	ID          int64
	Name, Email string
	ConfirmedAt time.Time
}

// Backfill copies every MetaBrainz user with a confirmed email into Synapse,
// one transaction per batch of users. Like the webhook it never overwrites a
// newer address or recreates a deleted user, so it is safe to rerun at any time.
func (a *Accounts) Backfill(ctx context.Context, metabrainz store.Querier, batch int) (BackfillStats, error) {
	var stats BackfillStats
	var after int64
	for {
		rows, err := metabrainz.Query(ctx,
			`SELECT id, name, email, email_confirmed_at FROM "user"
			 WHERE id > $1 AND NOT deleted AND email IS NOT NULL AND email_confirmed_at IS NOT NULL
			 ORDER BY id LIMIT $2`,
			after, batch,
		)
		if err != nil {
			return stats, fmt.Errorf("read metabrainz: %w", err)
		}
		page, err := pgx.CollectRows(rows, pgx.RowToStructByPos[metabrainzUser])
		if err != nil {
			return stats, fmt.Errorf("read metabrainz: %w", err)
		}
		if len(page) == 0 {
			return stats, nil
		}
		after = page[len(page)-1].ID

		confirmed := make([]ConfirmedEmail, 0, len(page))
		for _, u := range page {
			if !email.ValidAddress(u.Email) {
				stats.Invalid++
				continue
			}
			confirmed = append(confirmed, ConfirmedEmail{strconv.FormatInt(u.ID, 10), u.Name, u.Email, u.ConfirmedAt})
		}
		usersWritten, channelsWritten, err := a.EmailsConfirmed(ctx, confirmed)
		if err != nil {
			return stats, fmt.Errorf("write synapse: %w", err)
		}
		stats.Read += int64(len(page))
		stats.Users += usersWritten
		stats.Channels += channelsWritten
		slog.Info("backfill: batch", "last_id", after, "read", len(page),
			"users_written", usersWritten, "channels_written", channelsWritten, "total_read", stats.Read)
	}
}
