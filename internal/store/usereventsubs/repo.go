package usereventsubs

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Subscription struct {
	UserID      string    `json:"user_id"`
	TenantID    string    `json:"tenant_id"`
	EventType   string    `json:"event_type"`
	ChannelType string    `json:"channel_type"`
	IsEnabled   bool      `json:"is_enabled"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// All is the event_type of a row that switches a whole channel, and, as channel_type too, the row that
// switches the whole tenant. Those rows are off when disabled and on otherwise; they never subscribe to anything.
const All = "*"

// IsOn reports whether a channel is on for a user and event type: their own row if they have one,
// otherwise whether the event type lists the channel in its defaults.
func IsOn(row *Subscription, defaults []string, channelType string) bool {
	if row != nil {
		return row.IsEnabled
	}
	return slices.Contains(defaults, channelType)
}

type Repo struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

// UpsertBatch writes several rows in one transaction, so a settings change applies whole or not at all.
func (r *Repo) UpsertBatch(ctx context.Context, subs []Subscription) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Writing rows in key order keeps two concurrent batches for the same user from deadlocking.
	subs = slices.Clone(subs)
	slices.SortFunc(subs, func(a, b Subscription) int {
		return cmp.Or(cmp.Compare(a.TenantID, b.TenantID), cmp.Compare(a.EventType, b.EventType), cmp.Compare(a.ChannelType, b.ChannelType))
	})
	for _, s := range subs {
		if _, err := tx.Exec(ctx,
			`INSERT INTO user_event_subscriptions
			     (user_id, tenant_id, event_type, channel_type, is_enabled)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (user_id, tenant_id, event_type, channel_type)
			 DO UPDATE SET is_enabled = EXCLUDED.is_enabled`,
			s.UserID, s.TenantID, s.EventType, s.ChannelType, s.IsEnabled,
		); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (r *Repo) ListByUserTenant(ctx context.Context, userID, tenantID string) ([]Subscription, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT user_id, tenant_id, event_type, channel_type, is_enabled, created_at, updated_at
		 FROM user_event_subscriptions
		 WHERE user_id = $1 AND tenant_id = $2 ORDER BY event_type, channel_type`,
		userID, tenantID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Subscription
	for rows.Next() {
		var sub Subscription
		if err := rows.Scan(&sub.UserID, &sub.TenantID, &sub.EventType, &sub.ChannelType,
			&sub.IsEnabled, &sub.CreatedAt, &sub.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, sub)
	}
	return out, rows.Err()
}
