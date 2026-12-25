//go:build integration

package e2e_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

func TestMeChannels(t *testing.T) {
	e := setup(t)

	const token = "user-token-alice"
	const userID = "alice"
	e.stub.grant(token, userID)

	t.Run("list empty", func(t *testing.T) {
		resp := e.userDo("GET", "/v1/me/channels", nil, token)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("want 200, got %d", resp.StatusCode)
		}
		var chans []map[string]any
		decodeJSON(t, resp, &chans)
		if len(chans) != 0 {
			t.Fatalf("want empty list, got %d items", len(chans))
		}
	})

	t.Run("create channel", func(t *testing.T) {
		resp := e.userDo("POST", "/v1/me/channels", map[string]any{
			"channel_type": "webhook",
			"label":        "my webhook",
			"config":       map[string]string{"url": "http://example.com/hook"},
		}, token)
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("want 201, got %d", resp.StatusCode)
		}
		var out map[string]any
		decodeJSON(t, resp, &out)
		if _, ok := out["id"]; !ok {
			t.Fatalf("want id in response, got %v", out)
		}
	})

	t.Run("list after create", func(t *testing.T) {
		resp := e.userDo("GET", "/v1/me/channels", nil, token)
		var chans []map[string]any
		decodeJSON(t, resp, &chans)
		if len(chans) != 1 {
			t.Fatalf("want 1 channel, got %d", len(chans))
		}
		if chans[0]["channel_type"] != "webhook" {
			t.Fatalf("want channel_type=webhook, got %v", chans[0]["channel_type"])
		}
	})

	t.Run("create missing channel_type — 422", func(t *testing.T) {
		resp := e.userDo("POST", "/v1/me/channels", map[string]any{
			"label": "no type",
		}, token)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("want 422, got %d", resp.StatusCode)
		}
	})

	t.Run("delete channel", func(t *testing.T) {
		cr := e.userDo("POST", "/v1/me/channels", map[string]any{
			"channel_type": "webhook",
			"label":        "to delete",
			"config":       map[string]string{"url": "http://example.com/del"},
		}, token)
		var out map[string]any
		decodeJSON(t, cr, &out)
		id := int64(out["id"].(float64))

		del := e.userDo("DELETE", "/v1/me/channels/"+fmt.Sprintf("%d", id), nil, token)
		defer del.Body.Close()
		if del.StatusCode != http.StatusNoContent {
			t.Fatalf("want 204, got %d", del.StatusCode)
		}

		// Verify deletion.
		list := e.userDo("GET", "/v1/me/channels", nil, token)
		var remaining []map[string]any
		decodeJSON(t, list, &remaining)
		for _, ch := range remaining {
			if gotID := int64(ch["id"].(float64)); gotID == id {
				t.Fatalf("channel %d still present after delete", id)
			}
		}
	})

	t.Run("unauthorized without token — 401", func(t *testing.T) {
		resp := e.do("GET", "/v1/me/channels", nil, nil)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("want 401, got %d", resp.StatusCode)
		}
	})

	t.Run("user isolation — bob cannot see alice channels", func(t *testing.T) {
		const bobToken = "user-token-alice-isolation-bob"
		e.stub.grant(bobToken, "bob-isolation")

		resp := e.userDo("GET", "/v1/me/channels", nil, bobToken)
		var chans []map[string]any
		decodeJSON(t, resp, &chans)
		if len(chans) != 0 {
			t.Fatalf("bob should see 0 channels (not alice's), got %d", len(chans))
		}
	})
}

func TestMeTenantChannels(t *testing.T) {
	e := setup(t)

	const token = "user-token-bob"
	const userID = "bob"
	e.stub.grant(token, userID)

	tenantID := testTenantID

	// Create a user channel first.
	cr := e.userDo("POST", "/v1/me/channels", map[string]any{
		"channel_type": "webhook",
		"label":        "bob hook",
		"config":       map[string]string{"url": "http://localhost:19999/sink"},
	}, token)
	var out map[string]any
	decodeJSON(t, cr, &out)
	channelID := int64(out["id"].(float64))

	t.Run("assign channel to tenant", func(t *testing.T) {
		resp := e.userDo("PUT",
			"/v1/me/tenants/"+tenantID+"/channels/webhook",
			map[string]any{"channel_id": channelID},
			token,
		)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("want 204, got %d", resp.StatusCode)
		}
	})

	t.Run("list tenant channels — mapping present", func(t *testing.T) {
		resp := e.userDo("GET", "/v1/me/tenants/"+tenantID+"/channels", nil, token)
		var mappings []map[string]any
		decodeJSON(t, resp, &mappings)
		if len(mappings) != 1 {
			t.Fatalf("want 1 mapping, got %d", len(mappings))
		}
		if mappings[0]["channel_type"] != "webhook" {
			t.Fatalf("unexpected mapping: %v", mappings[0])
		}
	})

	t.Run("reassign replaces existing (radio-button)", func(t *testing.T) {
		cr2 := e.userDo("POST", "/v1/me/channels", map[string]any{
			"channel_type": "webhook",
			"label":        "bob hook 2",
			"config":       map[string]string{"url": "http://localhost:19999/sink2"},
		}, token)
		var out2 map[string]any
		decodeJSON(t, cr2, &out2)
		channelID2 := int64(out2["id"].(float64))

		resp := e.userDo("PUT",
			"/v1/me/tenants/"+tenantID+"/channels/webhook",
			map[string]any{"channel_id": channelID2},
			token,
		)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("want 204, got %d", resp.StatusCode)
		}

		list := e.userDo("GET", "/v1/me/tenants/"+tenantID+"/channels", nil, token)
		var mappings []map[string]any
		decodeJSON(t, list, &mappings)
		if len(mappings) != 1 {
			t.Fatalf("want 1 mapping after reassign, got %d", len(mappings))
		}
		gotID := int64(mappings[0]["user_channel_id"].(float64))
		if gotID != channelID2 {
			t.Fatalf("want user_channel_id=%d after reassign, got %d", channelID2, gotID)
		}
	})

	t.Run("remove tenant channel assignment", func(t *testing.T) {
		resp := e.userDo("DELETE",
			"/v1/me/tenants/"+tenantID+"/channels/webhook",
			nil, token,
		)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("want 204, got %d", resp.StatusCode)
		}

		list := e.userDo("GET", "/v1/me/tenants/"+tenantID+"/channels", nil, token)
		var mappings []map[string]any
		decodeJSON(t, list, &mappings)
		if len(mappings) != 0 {
			t.Fatalf("want 0 mappings after removal, got %d", len(mappings))
		}
	})
}

func TestMeTenantPreferences(t *testing.T) {
	e := setup(t)

	const token = "user-token-carol"
	const userID = "carol"
	e.stub.grant(token, userID)
	path := "/v1/me/tenants/" + testTenantID + "/preferences"

	type channelPrefs struct {
		Available bool            `json:"available"`
		ChannelID *int64          `json:"channel_id"`
		Enabled   bool            `json:"enabled"`
		Events    map[string]bool `json:"events"`
	}
	type prefs struct {
		Enabled  bool                    `json:"enabled"`
		Channels map[string]channelPrefs `json:"channels"`
	}
	get := func() prefs {
		var p prefs
		decodeJSON(t, e.userDo("GET", path, nil, token), &p)
		return p
	}
	patch := func(body map[string]any, want int) prefs {
		t.Helper()
		resp := e.userDo("PATCH", path, body, token)
		if resp.StatusCode != want {
			resp.Body.Close()
			t.Fatalf("PATCH %v: want %d, got %d", body, want, resp.StatusCode)
		}
		var p prefs
		decodeJSON(t, resp, &p)
		return p
	}
	patchErr := func(body map[string]any, wantStatus int, wantCode string) {
		t.Helper()
		resp := e.userDo("PATCH", path, body, token)
		var out map[string]any
		decodeJSON(t, resp, &out)
		if resp.StatusCode != wantStatus || out["code"] != wantCode {
			t.Fatalf("PATCH %v: want %d %s, got %d %v", body, wantStatus, wantCode, resp.StatusCode, out)
		}
	}
	addHook := func(label string) int64 {
		var out map[string]any
		decodeJSON(t, e.userDo("POST", "/v1/me/channels", map[string]any{
			"channel_type": "webhook", "label": label, "config": map[string]string{"url": "http://localhost:19999/sink"},
		}, token), &out)
		return int64(out["id"].(float64))
	}
	routedHook := func() int64 {
		id := get().Channels["webhook"].ChannelID
		if id == nil {
			return 0
		}
		return *id
	}
	var firstHook int64
	pinUpdatedAt := func() time.Time {
		var at time.Time
		if err := e.pool.QueryRow(e.ctx, `SELECT updated_at FROM user_event_subscriptions
			WHERE user_id = $1 AND event_type = 'recording_pin' AND channel_type = 'webhook'`, userID).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	// The dry run also counts the in-app notification, which no switch here affects.
	externalDeliveries := func() float64 {
		var out map[string]any
		decodeJSON(t, e.tenantDo("POST", "/v1/events?dry_run=true", map[string]any{
			"recipients": []string{userID}, "event_type": "recording_pin", "payload": testPinPayload(),
		}, e.apiKey), &out)
		n, _ := out["delivery_count"].(float64)
		return n - 1
	}
	waitDeliveries := func(want float64) {
		t.Helper()
		waitFor(t, 2*time.Second, func() bool { return externalDeliveries() == want })
	}

	t.Run("no channels: everything listed, only in_app available", func(t *testing.T) {
		p := get()
		if !p.Enabled {
			t.Fatal("want tenant switch on by default")
		}
		if in := p.Channels["in_app"]; !in.Available || !in.Enabled || !in.Events["follow"] {
			t.Fatalf("want in_app available and on, got %v", in)
		}
		if wh, ok := p.Channels["webhook"]; !ok || wh.Available || !wh.Enabled || wh.Events["recording_pin"] {
			t.Fatalf("want webhook listed, unavailable, switch on, recording_pin off: got %v", wh)
		}
	})

	t.Run("channel the user lacks: 409 channel_not_owned", func(t *testing.T) {
		patchErr(map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"recording_pin": true}}}},
			http.StatusConflict, "channel_not_owned")
	})

	t.Run("in_app, unknown channel or event: 400 with a code", func(t *testing.T) {
		patchErr(map[string]any{"channels": map[string]any{"in_app": map[string]any{"enabled": false}}}, http.StatusBadRequest, "channel_not_configurable")
		patchErr(map[string]any{"channels": map[string]any{"pigeon": map[string]any{"enabled": false}}}, http.StatusBadRequest, "channel_not_configurable")
		firstHook = addHook("carol hook")
		patchErr(map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"nope": true}}}}, http.StatusBadRequest, "unknown_event_type")
		if p := get(); p.Channels["webhook"].Events["recording_pin"] {
			t.Fatal("a rejected PATCH must change nothing")
		}
	})

	t.Run("unknown tenant: 404 tenant_not_found", func(t *testing.T) {
		var out map[string]any
		resp := e.userDo("GET", "/v1/me/tenants/nope/preferences", nil, token)
		decodeJSON(t, resp, &out)
		if resp.StatusCode != http.StatusNotFound || out["code"] != "tenant_not_found" {
			t.Fatalf("want 404 tenant_not_found, got %d %v", resp.StatusCode, out)
		}
	})

	t.Run("turning an event on delivers to the user's channel without assigning one", func(t *testing.T) {
		p := patch(map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"recording_pin": true}}}}, http.StatusOK)
		if wh := p.Channels["webhook"]; !wh.Available || !wh.Enabled || !wh.Events["recording_pin"] || wh.ChannelID == nil || *wh.ChannelID != firstHook {
			t.Fatalf("want webhook routed to %d with recording_pin on, got %+v", firstHook, wh)
		}
		waitDeliveries(1)
	})

	t.Run("channel switch off stops delivery but keeps the event choice", func(t *testing.T) {
		p := patch(map[string]any{"channels": map[string]any{"webhook": map[string]any{"enabled": false}}}, http.StatusOK)
		if wh := p.Channels["webhook"]; wh.Enabled || !wh.Events["recording_pin"] {
			t.Fatalf("want channel off with recording_pin kept, got %v", wh)
		}
		waitDeliveries(0)
		patch(map[string]any{"channels": map[string]any{"webhook": map[string]any{"enabled": true}}}, http.StatusOK)
		waitDeliveries(1)
	})

	t.Run("tenant switch off stops delivery on every channel", func(t *testing.T) {
		if p := patch(map[string]any{"enabled": false}, http.StatusOK); p.Enabled {
			t.Fatal("want tenant switch off")
		}
		waitDeliveries(0)
		patch(map[string]any{"enabled": true}, http.StatusOK)
		waitDeliveries(1)
	})

	t.Run("updated_at moves only when the value changes", func(t *testing.T) {
		before := pinUpdatedAt()
		patch(map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"recording_pin": true}}}}, http.StatusOK)
		if got := pinUpdatedAt(); !got.Equal(before) {
			t.Fatalf("re-sending the same value moved updated_at: %v -> %v", before, got)
		}
	})

	t.Run("a second channel doesn't move delivery; deleting the routed one moves it to the next", func(t *testing.T) {
		second := addHook("carol hook 2")
		waitDeliveries(1)
		if got := routedHook(); got != firstHook {
			t.Fatalf("want delivery still on %d, got %d", firstHook, got)
		}
		e.userDo("DELETE", fmt.Sprintf("/v1/me/channels/%d", firstHook), nil, token).Body.Close()
		waitDeliveries(1)
		if got := routedHook(); got != second {
			t.Fatalf("want delivery moved to %d, got %d", second, got)
		}
		e.userDo("DELETE", fmt.Sprintf("/v1/me/channels/%d", second), nil, token).Body.Close()
		waitDeliveries(0)
		if p := get(); p.Channels["webhook"].Available || p.Channels["webhook"].ChannelID != nil {
			t.Fatalf("want webhook unavailable with no channel, got %+v", p.Channels["webhook"])
		}
		firstHook = addHook("carol hook 3")
		waitDeliveries(1)
	})

	t.Run("event off", func(t *testing.T) {
		before := pinUpdatedAt()
		p := patch(map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"recording_pin": false}}}}, http.StatusOK)
		if p.Channels["webhook"].Events["recording_pin"] {
			t.Fatal("want recording_pin off")
		}
		if !pinUpdatedAt().After(before) {
			t.Fatal("want updated_at moved on change")
		}
		waitDeliveries(0)
	})
}

func TestMeFullFlow(t *testing.T) {
	e := setup(t)

	const token = "user-token-dave"
	const userID = "dave"
	e.stub.grant(token, userID)

	tenantID := testTenantID
	apiKey := e.apiKey

	// Gates 2 + 3 via /v1/me/* APIs.
	cr := e.userDo("POST", "/v1/me/channels", map[string]any{
		"channel_type": "webhook",
		"label":        "dave hook",
		"config":       map[string]string{"url": "http://localhost:19999/sink"},
	}, token)
	var out map[string]any
	decodeJSON(t, cr, &out)
	channelID := int64(out["id"].(float64))

	assignResp := e.userDo("PUT",
		"/v1/me/tenants/"+tenantID+"/channels/webhook",
		map[string]any{"channel_id": channelID},
		token,
	)
	assignResp.Body.Close()
	if assignResp.StatusCode != http.StatusNoContent {
		t.Fatalf("assign: want 204, got %d", assignResp.StatusCode)
	}

	subResp := e.userDo("PATCH", "/v1/me/tenants/"+tenantID+"/preferences",
		map[string]any{"channels": map[string]any{"webhook": map[string]any{"events": map[string]bool{"recording_pin": true}}}},
		token,
	)
	subResp.Body.Close()
	if subResp.StatusCode != http.StatusOK {
		t.Fatalf("subscribe: want 200, got %d", subResp.StatusCode)
	}

	// Wait for fanout cache to pick up the new subscription.
	e.waitForCacheWarm(apiKey, userID, "recording_pin")

	evResp := e.tenantDo("POST", "/v1/events", map[string]any{
		"recipients": []string{userID},
		"event_type": "recording_pin",
		"payload": map[string]any{
			"actor":     map[string]any{"username": "test-user", "url": "https://listenbrainz.org/user/test-user"},
			"recording": map[string]any{"type": "recording", "name": "Dope Shope", "artist_name": "Yo Yo Honey Singh"},
		},
	}, apiKey)
	defer evResp.Body.Close()
	if evResp.StatusCode != http.StatusAccepted {
		t.Fatalf("fire event: want 202, got %d", evResp.StatusCode)
	}
	n := pollDeliveryCount(e, parseEventID(t, evResp))
	if n != 1 {
		t.Fatalf("want 1 delivery, got %d", n)
	}
}
