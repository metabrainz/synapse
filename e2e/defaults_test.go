//go:build integration

package e2e_test

import (
	"net/http"
	"testing"

	"github.com/metabrainz/synapse/internal/eventtype"
	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

// nudgeEvent reaches webhooks by default, so the test needs no subscription to see a default delivered.
type nudgeEvent struct{}

func (nudgeEvent) EventName() string         { return "nudge" }
func (nudgeEvent) AllowedChannels() []string { return []string{eventspec.ChannelWebhook} }
func (nudgeEvent) DefaultChannels() []string { return []string{eventspec.ChannelWebhook} }
func (nudgeEvent) Schema() []byte            { return []byte(`{}`) }
func (nudgeEvent) SchemaVersion() string     { return "1" }

const defaultsAPIKey = "test-defaults-api-key"

var defaultsTenant = eventtype.Tenant{ID: "defaults", APIKey: defaultsAPIKey, Events: []eventspec.EventType{nudgeEvent{}}}

func TestDefaultChannelsDeliver(t *testing.T) {
	e := setup(t)
	const token, userID = "user-token-peter", "peter"
	e.stub.grant(token, userID)
	path := "/v1/me/tenants/defaults/preferences"

	deliveries := func() float64 {
		var out map[string]any
		decodeJSON(t, e.tenantDo("POST", "/v1/events?dry_run=true", map[string]any{
			"recipients": []string{userID}, "event_type": "nudge", "payload": map[string]any{},
		}, defaultsAPIKey), &out)
		n, _ := out["delivery_count"].(float64)
		return n
	}
	patch := func(body map[string]any) {
		t.Helper()
		resp := e.userDo("PATCH", path, body, token)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PATCH %v: want 200, got %d", body, resp.StatusCode)
		}
	}

	e.userDo("POST", "/v1/me/channels", map[string]any{
		"channel_type": "webhook", "label": "peter hook", "config": map[string]string{"url": "http://localhost:19999/sink"},
	}, token).Body.Close()

	var prefs struct {
		Channels map[string]struct {
			Events map[string]bool `json:"events"`
		} `json:"channels"`
	}
	decodeJSON(t, e.userDo("GET", path, nil, token), &prefs)
	if !prefs.Channels["webhook"].Events["nudge"] {
		t.Fatalf("want nudge on by default, got %+v", prefs.Channels)
	}
	if n := deliveries(); n != 1 {
		t.Fatalf("default with no setup: want 1 delivery, got %v", n)
	}

	patch(map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"nudge": false}}}})
	if n := deliveries(); n != 0 {
		t.Fatalf("turned off: want 0, got %v", n)
	}

	patch(map[string]any{"enabled": false, "channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"nudge": true}}}})
	if n := deliveries(); n != 0 {
		t.Fatalf("master off: want 0, got %v", n)
	}
	patch(map[string]any{"enabled": true})
	if n := deliveries(); n != 1 {
		t.Fatalf("master back on: want 1, got %v", n)
	}
}

func TestOnlySomeOutcomesAreEmailed(t *testing.T) {
	e := setup(t)
	e.mustExec(`INSERT INTO users (id) VALUES ('ansh')`)
	e.mustExec(`INSERT INTO user_channels (user_id, channel_type, config) VALUES ('ansh', 'email', '{"to": "ansh@example.com"}')`)
	deliveries := func(outcome string) float64 {
		var out map[string]any
		decodeJSON(t, e.tenantDo("POST", "/v1/events?dry_run=true", map[string]any{
			"recipients": []string{"ansh"}, "event_type": "data_export",
			"payload": map[string]any{"subject_id": "1", "outcome": outcome, "url": "https://listenbrainz.org/settings/export/"},
		}, e.apiKey), &out)
		n, _ := out["delivery_count"].(float64)
		return n
	}
	if n := deliveries("completed"); n != 2 { // in-app and email
		t.Fatalf("completed export: want 2 deliveries, got %v", n)
	}
	if n := deliveries("failed"); n != 1 { // in-app only
		t.Fatalf("failed export: want 1 delivery, got %v", n)
	}
}
