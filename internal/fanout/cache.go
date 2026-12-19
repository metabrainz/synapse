// cache.go — in-memory subscription cache invalidated via PG LISTEN/NOTIFY.
// The cache is rebuilt from Postgres on startup and after each notification.

package fanout

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/metabrainz/synapse/internal/eventtype"
	"github.com/metabrainz/synapse/internal/store/subscriptions"
)

const (
	rebuildInterval = 30 * time.Second
	listenChannel   = "subscription_changes"
)

// Cache is an in-memory subscription cache invalidated via PG LISTEN/NOTIFY.
// Lookups are O(1) per recipient.
type Cache struct {
	mu    sync.RWMutex
	exact map[string][]subscriptions.ActiveChannel // "tenantID:userID:eventType" → channels

	subs      *subscriptions.Repo
	pool      *pgxpool.Pool
	listenDSN string // direct Postgres DSN for LISTEN/NOTIFY, bypasses PgBouncer
	reg       *eventtype.Registry
}

// NewCache creates a cache backed by pool for query traffic.
// listenDSN must be a direct Postgres DSN (not PgBouncer) because LISTEN/NOTIFY
// requires a persistent session that PgBouncer transaction mode doesn't support.
func NewCache(pool *pgxpool.Pool, subs *subscriptions.Repo, listenDSN string, reg *eventtype.Registry) *Cache {
	if listenDSN == "" {
		listenDSN = pool.Config().ConnConfig.ConnString()
	}
	return &Cache{
		exact:     make(map[string][]subscriptions.ActiveChannel),
		subs:      subs,
		pool:      pool,
		listenDSN: listenDSN,
		reg:       reg,
	}
}

// Start warms the cache and runs the background refresh loop until ctx is cancelled.
func (c *Cache) Start(ctx context.Context) error {
	if err := c.rebuild(ctx); err != nil {
		return fmt.Errorf("initial cache build: %w", err)
	}

	go c.listen(ctx)
	return nil
}

// ListActiveForRecipients satisfies the fanout.Lookup interface. It resolves the
// active channels for a whole recipient set in one pass of in-memory map lookups —
// no DB round-trip regardless of how many recipients (≤5000) are supplied. An event
// type with default channels is resolved from the DB instead, since its defaults reach
// every user who hasn't turned them off and aren't cached.
func (c *Cache) ListActiveForRecipients(ctx context.Context, tenantID, eventType string, recipients []string) ([]subscriptions.ActiveChannel, error) {
	if defaults := c.reg.DefaultChannels(tenantID, eventType); len(defaults) > 0 {
		return c.subs.ListActiveForRecipients(ctx, tenantID, eventType, recipients, defaults)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()

	var out []subscriptions.ActiveChannel
	for _, userID := range recipients {
		out = append(out, c.exact[tenantID+":"+userID+":"+eventType]...)
	}
	return out, nil
}

// rebuild rebuilds the cache by listing all active subscriptions and building the exact map.
func (c *Cache) rebuild(ctx context.Context) error {
	entries, err := c.subs.ListAllForCache(ctx)
	if err != nil {
		return err
	}

	exact := make(map[string][]subscriptions.ActiveChannel, len(entries))

	for _, entry := range entries {
		// Gate 1: skip channel types not allowed by the static registry.
		if !c.reg.IsAllowed(entry.TenantID, entry.EventType, entry.ChannelType) {
			continue
		}
		key := entry.TenantID + ":" + entry.UserID + ":" + entry.EventType
		exact[key] = append(exact[key], entry.ActiveChannel)
	}

	c.mu.Lock()
	c.exact = exact
	c.mu.Unlock()
	return nil
}

// listen opens a dedicated raw connection to Postgres (bypassing PgBouncer) and
// blocks on LISTEN subscription_changes. Reconnects automatically on connection
// loss with exponential backoff capped at 30s. WaitForNotification is bounded by
// rebuildInterval so the cache rebuilds periodically even if no NOTIFY arrives.
func (c *Cache) listen(ctx context.Context) {
	backoff := time.Second

	for {
		if ctx.Err() != nil {
			return
		}

		err := c.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("cache listen: connection lost, reconnecting", "err", err, "backoff", backoff)

		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (c *Cache) listenOnce(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, c.listenDSN)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "LISTEN "+listenChannel); err != nil {
		return fmt.Errorf("LISTEN: %w", err)
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		waitCtx, cancel := context.WithTimeout(ctx, rebuildInterval)
		_, err := conn.WaitForNotification(waitCtx)
		cancel()

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && waitCtx.Err() == nil {
			return fmt.Errorf("wait: %w", err)
		}
		if err := c.rebuild(ctx); err != nil {
			slog.Error("cache rebuild", "err", err)
		}
	}
}
