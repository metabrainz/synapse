package email

import (
	"encoding/json"
	"testing"
)

func testTransform(t *testing.T, eventType string, payload json.RawMessage, wantTemplateID string, want map[string]string) {
	t.Helper()
	ctx := transformContext{
		ToName:                  "Ansh",
		NotificationSettingsURL: "https://listenbrainz.org/settings/notifications",
	}
	templateID, params, err := transformPayload(eventType, payload, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if templateID != wantTemplateID {
		t.Fatalf("templateID = %q, want %q", templateID, wantTemplateID)
	}
	var got map[string]string
	if err := json.Unmarshal(params, &got); err != nil {
		t.Fatal(err)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("params[%q] = %q, want %q", k, got[k], v)
		}
	}
}

func TestTransformPersonalRecommendation(t *testing.T) {
	testTransform(t, "personal_recording_recommendation",
		json.RawMessage(`{
			"actor": {"username": "user", "url": "https://listenbrainz.org/user/user"},
			"recording": {
				"type": "recording",
				"name": "Song Name",
				"artist_name": "Artist Name",
				"url": "https://listenbrainz.org/recording/abc",
				"album_art_url": "https://example.com/cover.jpg"
			},
			"message": "you have to hear this"
		}`),
		"personal-recommendation",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "user",
			"track_name":                "Song Name",
			"track_artist":              "Artist Name",
			"track_url":                 "https://listenbrainz.org/recording/abc",
			"album_art_url":             "https://example.com/cover.jpg",
			"message":                   "you have to hear this",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformFollow(t *testing.T) {
	testTransform(t, "follow",
		json.RawMessage(`{
			"actor": {"username": "rob", "url": "https://listenbrainz.org/user/rob"}
		}`),
		"follow",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "rob",
			"from_url":                  "https://listenbrainz.org/user/rob",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformRecordingRecommendation(t *testing.T) {
	testTransform(t, "recording_recommendation",
		json.RawMessage(`{
			"actor": {"username": "rob", "url": "https://listenbrainz.org/user/rob"},
			"recording": {
				"type": "recording",
				"name": "Bohemian Rhapsody",
				"artist_name": "Queen",
				"url": "https://listenbrainz.org/recording/xyz",
				"album_art_url": "https://example.com/cover.jpg"
			}
		}`),
		"recording-recommendation",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "rob",
			"track_name":                "Bohemian Rhapsody",
			"track_artist":              "Queen",
			"track_url":                 "https://listenbrainz.org/recording/xyz",
			"album_art_url":             "https://example.com/cover.jpg",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformRecordingPin(t *testing.T) {
	testTransform(t, "recording_pin",
		json.RawMessage(`{
			"actor": {"username": "rob", "url": "https://listenbrainz.org/user/rob"},
			"recording": {
				"type": "recording",
				"name": "Bohemian Rhapsody",
				"artist_name": "Queen",
				"url": "https://listenbrainz.org/recording/xyz"
			},
			"message": "all time classic"
		}`),
		"recording-pin",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "rob",
			"track_name":                "Bohemian Rhapsody",
			"track_artist":              "Queen",
			"track_url":                 "https://listenbrainz.org/recording/xyz",
			"message":                   "all time classic",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformCbReview(t *testing.T) {
	testTransform(t, "cb_review",
		json.RawMessage(`{
			"actor": {"username": "rob", "url": "https://listenbrainz.org/user/rob"},
			"entity": {"type": "release_group", "mbid": "8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43", "name": "Kind of Blue", "url": "https://listenbrainz.org/album/8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43/"},
			"review": {"id": "0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a", "rating": 5}
		}`),
		"cb-review",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "rob",
			"entity_name":               "Kind of Blue",
			"entity_url":                "https://critiquebrainz.org/review/0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformThanks(t *testing.T) {
	testTransform(t, "thanks",
		json.RawMessage(`{
			"actor": {"username": "rob", "url": "https://listenbrainz.org/user/rob"},
			"recording": {
				"type": "recording",
				"name": "Bohemian Rhapsody",
				"artist_name": "Queen",
				"url": "https://listenbrainz.org/recording/xyz",
				"album_art_url": "https://example.com/cover.jpg"
			},
			"message": "great rec!"
		}`),
		"thanks",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "rob",
			"track_name":                "Bohemian Rhapsody",
			"track_artist":              "Queen",
			"track_url":                 "https://listenbrainz.org/recording/xyz",
			"album_art_url":             "https://example.com/cover.jpg",
			"message":                   "great rec!",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformNotification(t *testing.T) {
	testTransform(t, "notification",
		json.RawMessage(`{
			"actor": {"username": "admin", "url": "https://listenbrainz.org/user/admin"},
			"message": "Your listening streak hit 100 days!"
		}`),
		"notification",
		map[string]string{
			"to_name":                   "Ansh",
			"from_name":                 "admin",
			"message":                   "Your listening streak hit 100 days!",
			"notification_settings_url": "https://listenbrainz.org/settings/notifications",
		},
	)
}

func TestTransformPayload_UnknownEvent(t *testing.T) {
	_, _, err := transformPayload("unknown", json.RawMessage(`{}`), transformContext{})
	if err == nil {
		t.Fatal("expected error")
	}
	pe, ok := err.(interface{ Permanent() bool })
	if !ok || !pe.Permanent() {
		t.Fatalf("expected permanent error, got %v", err)
	}
}

func TestTransformTaskEmails(t *testing.T) {
	ctx := transformContext{ToName: "ansh", NotificationSettingsURL: "https://listenbrainz.org/settings/notifications"}
	for name, tc := range map[string]struct {
		eventType, payload, wantTemplate string
		want                             map[string]any
	}{
		"export completed": {"data_export",
			`{"subject_id":"7","outcome":"completed","url":"https://listenbrainz.org/settings/export/","expires_at":1798156800}`,
			"task", map[string]any{"to_name": "ansh", "event_type": "data_export", "outcome": "completed",
				"url": "https://listenbrainz.org/settings/export/", "expires_on": "25 December 2026",
				"notification_settings_url": "https://listenbrainz.org/settings/notifications"}},
		"spotify token expiring": {"listens_sync",
			`{"subject_id":"spotify","service":{"id":"spotify","name":"Spotify"},"outcome":"warning","reason":"token_expiring","url":"https://listenbrainz.org/settings/music-services/details/","expires_at":1798156800}`,
			"task", map[string]any{"event_type": "listens_sync", "outcome": "warning", "reason": "token_expiring",
				"service_id": "spotify", "service_name": "Spotify", "expires_on": "25 December 2026"}},
		"account paused": {"account_status",
			`{"subject_id":"account","outcome":"paused","url":"https://metabrainz.org/contact"}`,
			"account-status", map[string]any{"to_name": "ansh", "outcome": "paused", "url": "https://metabrainz.org/contact"}},
		"failed export stays in-app": {"data_export", `{"subject_id":"8","outcome":"failed","url":"https://listenbrainz.org/settings/export/"}`, "", nil},
		"sync retrying stays in-app": {"listens_sync", `{"subject_id":"spotify","outcome":"failed"}`, "", nil},
	} {
		templateID, params, err := transformPayload(tc.eventType, json.RawMessage(tc.payload), ctx)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if templateID != tc.wantTemplate {
			t.Fatalf("%s: template %q, want %q", name, templateID, tc.wantTemplate)
		}
		var got map[string]any
		_ = json.Unmarshal(params, &got)
		for k, v := range tc.want {
			if got[k] != v {
				t.Errorf("%s: params[%q] = %v, want %v", name, k, got[k], v)
			}
		}
	}
}
