# Tenant Integration

A tenant is a MetaBrainz service that publishes events to Synapse (ListenBrainz today). The tenant picks the recipients and renders notifications; Synapse stores them, filters external deliveries by each user's subscriptions, and serves the inbox.

## 1. Register the tenant

Tenants are defined in code and config; there is no admin API.

**Event types** — `internal/eventtype/<tenant>/`, one `.go` and one `.json` (JSON Schema, draft-07) per event type:

```go
func (followEvent) EventName() string { return "follow" }
func (followEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelWebhook, eventspec.ChannelTelegram, eventspec.ChannelEmail, eventspec.ChannelInApp}
}
func (followEvent) SchemaVersion() string { return "1" }
func (followEvent) Schema() []byte        { return followSchema }
func (followEvent) Telegram() string      { return `{{str .Payload "actor" "username"}} started following you` }
```

- Include `ChannelInApp` for events that belong in the inbox.
- An event that allows Telegram must implement `Telegram()`; startup panics otherwise.
- List every event in the tenant's `All` slice and add the tenant to `KnownTenants` in `internal/eventtype/registry.go`.
- Each schema is published in `/openapi.json` as the component `<tenant>.<event_type>`. `make types` turns every tenant's schemas into TypeScript (`import type { listenbrainz } from "@metabrainz/synapse-types"`, then `listenbrainz.FollowEvent`) and Python (`synapse_events.<tenant>`) types.

**Config** — `tenants.<id>` in `config.yaml`:

| Key | Purpose |
|---|---|
| `api_key` | Bearer token for `/v1/events`. Keep it in the secret store. |
| `email_from` | Sender address; email deliveries fail without it. |
| `notification_settings_url` | Settings link in emails. |
| `in_app_retention_days` | Inbox lifetime of a notification. Default 30. |
| `stream_origins` | Browser origins allowed to call `/v1/me/*` and open the live stream. Exact match, one per environment. |

## 2. Publish events

```json
{
  "event_type": "follow",
  "recipients": ["1234", "5678"],
  "payload": {"actor": {"username": "example_user", "url": "https://listenbrainz.org/user/example_user"}},
  "idempotency_key": "follow:example_user:1234"
}
```

- `recipients`: MetaBrainz user IDs (OAuth `sub`), 1–5000, duplicates removed. Split larger audiences into several events.
- `payload`: validated against the schema, stored and returned to your UI unchanged. Put everything the UI needs to render in it.
- `idempotency_key`: optional. A repeat within the event retention window (`--event-age`, 90 days by default) returns the original event. Derive it from the event, not per attempt.

**HTTP:** `POST /v1/events` with `Authorization: Bearer <api_key>`.

| Status | Meaning |
|---|---|
| 202 | Stored: `{"event_id", "delivery_count"}` |
| 200 | Duplicate idempotency key (`"deduplicated": true`) or dry run |
| 400 | Unknown event type, bad recipients, or schema failure |
| 401 | Bad API key |
| 429 | Rate limited |

`?dry_run=true` returns `delivery_count` without writing. `GET /v1/events/{id}/deliveries` shows each result; in-app ones are `DELIVERED`. OpenAPI: `GET /openapi.json`, Swagger UI: `GET /docs`.

**AMQP:** the same JSON plus `"tenant_id"`, published to exchange `events.ingest` with routing key `event`. Invalid messages are logged and dropped, so try new event types over HTTP with `dry_run` first.

## 3. Inbox

All inbox routes take the user's OAuth token:

- `synapse:notifications:inbox`: notification routes and streams. Safe to put on the token the browser holds.
- `synapse:notifications`: everything, including channels, subscriptions and preferences. Keep it on your backend.

Both scopes are restricted: ask a MetaBrainz admin to grant them to your OAuth client before you request them, or login fails with `invalid_scope`. Full list in [Reading notifications](architecture.md#reading-notifications).

| UI | Route |
|---|---|
| Badge | `GET /v1/me/tenants/{tenant}/notifications/unread-count` |
| List | `GET /v1/me/tenants/{tenant}/notifications?limit=25`, then `before_id=<next_cursor>`; also returns the badge count as `unread_count` |
| Open one | `POST /v1/me/tenants/{tenant}/notifications/{id}/read` |
| Mark all read | `POST /v1/me/tenants/{tenant}/notifications/read-all` |
| Remove | `DELETE /v1/me/tenants/{tenant}/notifications/{id}` |
| Remove all | `POST /v1/me/tenants/{tenant}/notifications/dismiss-all` |

Your page can call these routes directly if its origin is in `stream_origins`. Responses carry `Access-Control-Allow-Origin` for an allowed origin, 401 and 403 included, so the page can refresh its token or hide the bell. The preflight needs no token and answers `204`, allowing `GET`, `POST`, `PUT`, `PATCH` and `DELETE` with the `Authorization` and `Content-Type` headers, cached for 600 s. Cookies are never allowed. Routes without a tenant in the path, such as `/v1/me/channels`, allow any tenant's origins.

A notification has `id`, `event_type`, `payload`, `created_at`, `expires_at`, and `read_at` once read. In TypeScript, `listenbrainz.Notification` (one per tenant) types `payload` by `event_type`, so a `switch` on `event_type` narrows it, and a function generic over `K` in `Notification<K>` can look up a handler per event type without casts. Skip unknown `event_type`s so a new type doesn't break an older frontend.

External channels are opt-in per user: `/v1/me/channels` to link one, `PUT /v1/me/tenants/{tenant}/channels/{channel_type}` to pick which one a tenant uses when they have several (otherwise the oldest is used), `PATCH /v1/me/tenants/{tenant}/preferences` to turn event types on or off per channel (`GET` on the same path shows them). In-app needs none of this.

## 4. Live updates

Live updates let the badge change without the page polling. Synapse never sends notifications over the stream; it only says "something changed", and your page refetches the count the normal way.

```
browser ── 1. open stream, Authorization: Bearer <MusicBrainz token> ──▶ Synapse
browser ◀─ 2. "inbox" event ─────────────────────────────────────────── Synapse
browser ── 3. refetch the count ──▶ your backend ──▶ Synapse
```

### What you build

**Backend:** nothing. The browser uses the MusicBrainz token it already has.

**Frontend:** open the stream with `fetch` and refetch when told to. `EventSource` can't send the `Authorization` header, so it can't be used.

```
GET <synapse>/v1/stream/tenants/{tenant}/notifications
Authorization: Bearer <MusicBrainz token>
```

Your page's origin must be listed in `stream_origins`. The stream sends two kinds of events:

| Event | Meaning | What to do |
|---|---|---|
| `inbox` | A notification arrived, or the user read or dismissed one somewhere | Refetch the unread count |
| `ping` | Every 25 s, to show the stream is alive | Nothing |

### Reconnecting

The stream closes regularly: after about 15 minutes, when Synapse restarts, or when the network drops. Reconnect every time:

- **401:** the token expired. Refresh it (`refreshMBToken` in ListenBrainz), then reconnect.
- **Anything else:** wait a random time and reconnect.

Since anything can happen while the stream is closed, refetch the count every time it opens.

### Copy this

```js
// Returns a function that closes the stream for good, e.g. on logout or unmount.
function connectInbox({ synapse, tenant, getToken, refreshToken, refetch }) {
  let ctrl, watchdog, stopped = false, delay = 5000;

  // Wait a random time, then reconnect. The random wait stops every user
  // reconnecting at the same moment.
  const retry = () => {
    ctrl?.abort();
    clearTimeout(watchdog);
    if (stopped) return;
    setTimeout(open, Math.random() * delay);
    delay = Math.min(delay * 2, 60000);
  };

  // No event for 60 s means the connection is dead, e.g. after the laptop slept.
  // Armed before fetch too, so a connect that hangs is also retried.
  const alive = () => {
    clearTimeout(watchdog);
    watchdog = setTimeout(retry, 60000);
  };

  const stop = () => {
    stopped = true;
    ctrl?.abort();
    clearTimeout(watchdog);
  };

  async function open() {
    if (stopped) return;
    ctrl = new AbortController();
    alive();
    try {
      const res = await fetch(`${synapse}/v1/stream/tenants/${tenant}/notifications`, {
        headers: { Authorization: `Bearer ${getToken()}` },
        signal: ctrl.signal,
      });
      if (res.status === 401) {
        await refreshToken();
        return retry();
      }
      // Retrying can't fix these: missing scope, wrong tenant, or the cross-tenant preference is off.
      if (res.status === 403 || res.status === 404) return stop();
      if (!res.ok) return retry();

      delay = 5000;
      alive();
      refetch();

      const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
      let buf = "";
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += value;
        // Events end with a blank line; a proxy may have rewritten \n to \r\n.
        let end;
        while ((end = /\r?\n\r?\n/.exec(buf))) {
          const event = /^event: ?(.*?)\r?$/m.exec(buf.slice(0, end.index))?.[1];
          buf = buf.slice(end.index + end[0].length);
          alive();
          // Wait up to 3 s so users notified together don't all refetch at once.
          if (event === "inbox") setTimeout(refetch, Math.random() * 3000);
        }
      }
    } catch (err) {
      if (err.name === "AbortError") return;
    }
    retry();
  }

  open();
  return stop;
}
```

### Good to know

- **Several `inbox` events in a row mean the same as one.** Some may be dropped. Never count them; always refetch.
- **Hidden tabs:** skip the refetch and do it on `visibilitychange`. Refetch the list only if it is open.
- **Sound:** play it when the refetched count is higher than the last one, not on the first count after page load.
- **If live updates are down**, nothing is lost. The inbox stays correct and catches up on the next refetch.
- **Proxy:** serve the stream over HTTP/2 with response buffering off. Browsers allow only six HTTP/1.1 connections per site, and a few open tabs use them up.
- **All tenants in one inbox:** use `/v1/me/notifications…` and `/v1/stream/notifications`. Both need the user's `cross_tenant_notifications` preference.

| Status | Cause | What to do |
|---|---|---|
| 401 | Token missing or expired | Refresh the token, reconnect |
| 403 | Token lacks `synapse:notifications:inbox` (`insufficient_scope`), or global stream while `cross_tenant_notifications` is off | Log in again with the scope; use the tenant stream |
| 404 | Unknown tenant | Fix the URL |
| 429 | The user has more than 32 streams open | Back off |
| 503 | Live updates are down | Back off; the inbox still works |
