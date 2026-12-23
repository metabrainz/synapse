package listenbrainz

import (
	"encoding/json"
	"testing"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

func TestTaskEmails(t *testing.T) {
	for name, tc := range map[string]struct {
		event        eventspec.EmailRenderer
		payload      string
		wantTemplate string // "" means no email
		want         map[string]any
	}{
		"export completed": {DataExport,
			`{"subject_id":"7","outcome":"completed","url":"https://listenbrainz.org/settings/export/","expires_at":1798156800}`,
			"task", map[string]any{"event_type": "data_export", "outcome": "completed",
				"url": "https://listenbrainz.org/settings/export/", "expires_on": "25 December 2026"}},
		"importer error": {ListensSync,
			`{"subject_id":"spotify","service":{"id":"spotify","name":"Spotify"},"outcome":"action_needed","reason":"token_revoked","url":"https://listenbrainz.org/settings/music-services/details/"}`,
			"task", map[string]any{"outcome": "action_needed", "reason": "token_revoked", "service_id": "spotify", "service_name": "Spotify"}},
		"spotify token expiring": {ListensSync,
			`{"subject_id":"spotify","service":{"id":"spotify","name":"Spotify"},"outcome":"warning","reason":"token_expiring","expires_at":1798156800}`,
			"task", map[string]any{"outcome": "warning", "expires_on": "25 December 2026"}},
		"account paused": {AccountStatus, `{"subject_id":"account","outcome":"paused","url":"https://metabrainz.org/contact"}`,
			"account-status", map[string]any{"outcome": "paused", "url": "https://metabrainz.org/contact"}},
		"account unpaused, no link": {AccountStatus, `{"subject_id":"account","outcome":"unpaused"}`,
			"account-status", map[string]any{"outcome": "unpaused", "url": ""}},
		"failed export stays in-app": {DataExport, `{"subject_id":"8","outcome":"failed","url":"https://listenbrainz.org/settings/export/"}`, "", nil},
		"sync retrying stays in-app": {ListensSync, `{"subject_id":"spotify","outcome":"failed"}`, "", nil},
	} {
		templateID, params, ok := tc.event.Email(json.RawMessage(tc.payload))
		if ok != (tc.wantTemplate != "") || templateID != tc.wantTemplate {
			t.Fatalf("%s: template %q, ok %v", name, templateID, ok)
		}
		for k, v := range tc.want {
			if params[k] != v {
				t.Errorf("%s: params[%q] = %v, want %v", name, k, params[k], v)
			}
		}
	}
}
