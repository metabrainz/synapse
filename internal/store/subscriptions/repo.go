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

// routed takes candidate subscriptions (user_id, tenant_id, event_type, channel_type) and returns them with
// the channel each is delivered to: the one the user assigned to the tenant, else their oldest active channel
// of the type, so a user never has to assign one for a setting to deliver. A disabled assignment delivers
// nothing. Rows with event_type '*' are the user's tenant and channel switches: when one is off, nothing is
// delivered on the channels it covers.
func routed(candidates string) string {
	return `
	FROM (` + candidates + `) event_sub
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
	WHERE NOT EXISTS (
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
}

// subscribed is every subscription the user turned on.
const subscribed = `
	SELECT user_id, tenant_id, event_type, channel_type FROM user_event_subscriptions
	WHERE is_enabled = TRUE AND event_type <> '*'`

// ListActiveForRecipients resolves the recipients' channels for one event type in one query: those they
// subscribed to, plus each of defaultChannels they haven't turned off.
func (r *Repo) ListActiveForRecipients(ctx context.Context, tenantID, eventType string, recipients, defaultChannels []string) ([]ActiveChannel, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT event_sub.user_id, u.username, channel.id, channel.channel_type, channel.config`+routed(subscribed+`
		   AND tenant_id = $1 AND event_type = $2 AND user_id = ANY($3)
		 UNION ALL
		 SELECT recipient, $1, $2, default_channel
		 FROM unnest($3::text[]) recipient CROSS JOIN unnest($4::text[]) default_channel
		 WHERE NOT EXISTS (
		     SELECT 1 FROM user_event_subscriptions own_choice
		     WHERE own_choice.user_id      = recipient
		       AND own_choice.tenant_id    = $1
		       AND own_choice.event_type   = $2
		       AND own_choice.channel_type = default_channel)`),
		tenantID, eventType, recipients, defaultChannels,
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

// ListAllForCache loads every routed subscription with full routing context. Default channels aren't
// included: there would be one per user per event type, so ListActiveForRecipients resolves them per event.
// Gate 1 is filtered in the cache rebuild loop.
func (r *Repo) ListAllForCache(ctx context.Context) ([]CacheEntry, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT event_sub.user_id, u.username, event_sub.tenant_id, event_sub.event_type,
		        channel.id, channel.channel_type, channel.config`+routed(subscribed),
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
