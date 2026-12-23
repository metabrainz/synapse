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
	templateID, params, err := transformPayload(eventType, payload, ctx, nil)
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
	_, _, err := transformPayload("unknown", json.RawMessage(`{}`), transformContext{}, nil)
	if err == nil {
		t.Fatal("expected error")
	}
	pe, ok := err.(interface{ Permanent() bool })
	if !ok || !pe.Permanent() {
		t.Fatalf("expected permanent error, got %v", err)
	}
}

type fakeRenderer struct{ ok bool }

func (r fakeRenderer) Email(json.RawMessage) (string, map[string]any, bool) {
	return "task", map[string]any{"outcome": "completed"}, r.ok
}

func TestTransformUsesTheEventsOwnEmail(t *testing.T) {
	ctx := transformContext{ToName: "ansh", NotificationSettingsURL: "https://listenbrainz.org/settings/notifications"}
	templateID, params, err := transformPayload("data_export", json.RawMessage(`{}`), ctx, fakeRenderer{ok: true})
	var got map[string]any
	_ = json.Unmarshal(params, &got)
	if err != nil || templateID != "task" || got["outcome"] != "completed" || got["to_name"] != "ansh" ||
		got["notification_settings_url"] != ctx.NotificationSettingsURL {
		t.Fatalf("template %q, params %v, err %v", templateID, got, err)
	}
	if templateID, _, err := transformPayload("data_export", json.RawMessage(`{}`), ctx, fakeRenderer{}); templateID != "" || err != nil {
		t.Fatalf("payload without an email: template %q, err %v", templateID, err)
	}
}
