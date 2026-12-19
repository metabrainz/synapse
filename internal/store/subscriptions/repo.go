// Package subscriptions resolves which delivery channels should receive an event.
// Gate 1 (tenant channel rules) is enforced in the application layer via the static
// registry. This package enforces Gates 2 (which of the user's channels a tenant routes to) and 3 (user subscription).
package subscriptions

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ActiveChannel is the minimal shape the fanout needs per matched subscription.
// UserID is the recipient — recorded on each delivery so it survives channel deletion.
type ActiveChannel struct {
	UserID      string
	Username    string
	ChannelID   int64
	ChannelType string
	Config      json.RawMessage
}

type Repo struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

// routedSubscriptions is every enabled subscription with the channel it is delivered to: the one the user
// assigned to the tenant, else their oldest active channel of the type, so a user never has to assign one
// for a setting to deliver. A disabled assignment delivers nothing. Rows with event_type '*' are the user's
// tenant and channel switches: when one is off, nothing is delivered on the channels it covers.
const routedSubscriptions = `
	FROM user_event_subscriptions event_sub
	JOIN users u ON u.id = event_sub.user_id
	JOIN user_channels channel
	  ON channel.id = COALESCE(
	         (SELECT mapping.user_channel_id FROM user_tenant_channel_mapping mapping
	          WHERE mapping.user_id      = event_sub.user_id
	            AND mapping.tenant_id    = event_sub.tenant_id
	            AND mapping.channel_type = event_sub.channel_type),
	         (SELECT oldest.id FROM user_channels oldest
	          WHERE oldest.user_id      = event_sub.user_id
	            AND oldest.channel_type = event_sub.channel_type
	            AND oldest.is_active    = TRUE
	          ORDER BY oldest.id LIMIT 1))
	 AND channel.is_active = TRUE
	WHERE event_sub.is_enabled = TRUE
	  AND event_sub.event_type <> '*'
	  AND NOT EXISTS (
	      SELECT 1 FROM user_tenant_channel_mapping disabled
	      WHERE disabled.user_id      = event_sub.user_id
	        AND disabled.tenant_id    = event_sub.tenant_id
	        AND disabled.channel_type = event_sub.channel_type
	        AND disabled.is_enabled   = FALSE)
	  AND NOT EXISTS (
	      SELECT 1 FROM user_event_subscriptions switched_off
	      WHERE switched_off.user_id      = event_sub.user_id
	        AND switched_off.tenant_id    = event_sub.tenant_id
	        AND switched_off.event_type   = '*'
	        AND switched_off.channel_type IN ('*', event_sub.channel_type)
	        AND switched_off.is_enabled   = FALSE)`

// ListActiveForRecipients resolves active channels for many recipients in one query.
// It is the DB fallback for the fanout; production resolves from the in-memory Cache.
func (r *Repo) ListActiveForRecipients(ctx context.Context, tenantID, eventType string, recipients []string) ([]ActiveChannel, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT event_sub.user_id, u.username, channel.id, channel.channel_type, channel.config`+routedSubscriptions+`
		   AND event_sub.tenant_id  = $1
		   AND event_sub.event_type = $2
		   AND event_sub.user_id    = ANY($3)`,
		tenantID, eventType, recipients,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ActiveChannel
	for rows.Next() {
		var channel ActiveChannel
		if err := rows.Scan(&channel.UserID, &channel.Username, &channel.ChannelID, &channel.ChannelType, &channel.Config); err != nil {
			return nil, err
		}
		out = append(out, channel)
	}
	return out, rows.Err()
}

// CacheEntry is a fully-qualified subscription row used to populate the fanout cache.
// UserID comes from the embedded ActiveChannel.
type CacheEntry struct {
	TenantID  string
	EventType string
	ActiveChannel
}

// ListAllForCache loads every routed subscription with full routing context.
// Gate 1 is filtered in the cache rebuild loop.
func (r *Repo) ListAllForCache(ctx context.Context) ([]CacheEntry, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT event_sub.user_id, u.username, event_sub.tenant_id, event_sub.event_type,
		        channel.id, channel.channel_type, channel.config`+routedSubscriptions,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []CacheEntry
	for rows.Next() {
		var entry CacheEntry
		if err := rows.Scan(
			&entry.UserID, &entry.Username, &entry.TenantID, &entry.EventType,
			&entry.ChannelID, &entry.ChannelType, &entry.Config,
		); err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, rows.Err()
}
