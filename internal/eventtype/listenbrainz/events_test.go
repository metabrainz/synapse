package listenbrainz

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"text/template"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
	"github.com/metabrainz/synapse/internal/eventtype/tmpl"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

// renderData mirrors the fields the Telegram adapter exposes to templates.
type renderData struct {
	TenantID   string
	UserID     string
	EventType  string
	Payload    map[string]any
	RawPayload string
}

func mustRender(t *testing.T, tmplSrc, payloadJSON string) string {
	t.Helper()
	tpl := template.Must(template.New("t").Funcs(tmpl.FuncMap).Parse(tmplSrc))
	var payload map[string]any
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("bad fixture json: %v", err)
	}
	var buf bytes.Buffer
	if err := tpl.Execute(&buf, renderData{Payload: payload}); err != nil {
		t.Fatalf("render: %v", err)
	}
	return buf.String()
}

func compile(t *testing.T, et eventspec.EventType) *jsonschema.Schema {
	t.Helper()
	c := jsonschema.NewCompiler()
	key := et.EventName() + ".json"
	if err := c.AddResource(key, bytes.NewReader(et.Schema())); err != nil {
		t.Fatalf("[%s] add schema: %v", et.EventName(), err)
	}
	s, err := c.Compile(key)
	if err != nil {
		t.Fatalf("[%s] compile schema: %v", et.EventName(), err)
	}
	return s
}

func validateSchema(t *testing.T, s *jsonschema.Schema, payloadJSON string) error {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(payloadJSON), &v); err != nil {
		t.Fatalf("bad fixture json: %v", err)
	}
	return s.Validate(v)
}

func TestEvents(t *testing.T) {
	cases := []struct {
		et         eventspec.EventType
		good       string
		wantRender string
	}{
		{
			et:         Listen,
			good:       `{"actor":{"username":"anshgoyal","url":"https://listenbrainz.org/user/anshgoyal"},"listen":{"listened_at":1234567890},"recording":{"type":"recording","name":"Bohemian Rhapsody","artist_name":"Queen"}}`,
			wantRender: "🎵 anshgoyal listened to Bohemian Rhapsody by Queen",
		},
		{
			et:         RecordingRecommendation,
			good:       `{"actor":{"username":"recommender","url":"https://listenbrainz.org/user/recommender"},"recording":{"type":"recording","name":"Paranoid Android","artist_name":"Radiohead"}}`,
			wantRender: "🎵 recommender recommended Paranoid Android by Radiohead",
		},
		{
			et:         PersonalRecordingRecommendation,
			good:       `{"actor":{"username":"sender","url":"https://listenbrainz.org/user/sender"},"recording":{"type":"recording","name":"Exit Music","artist_name":"Radiohead"},"message":"you have to hear this"}`,
			wantRender: "💌 sender recommended Exit Music by Radiohead to you\n\n\"you have to hear this\"",
		},
		{
			et:         RecordingPin,
			good:       `{"actor":{"username":"pinner","url":"https://listenbrainz.org/user/pinner"},"recording":{"type":"recording","name":"Karma Police","artist_name":"Radiohead"},"message":"on repeat"}`,
			wantRender: "📌 pinner pinned Karma Police by Radiohead\n\n\"on repeat\"",
		},
		{
			et:         Thanks,
			good:       `{"actor":{"username":"grateful","url":"https://listenbrainz.org/user/grateful"},"recording":{"type":"recording","name":"No Surprises","artist_name":"Radiohead"},"message":"thank you"}`,
			wantRender: "🙏 grateful thanked you for recommending No Surprises by Radiohead\n\n\"thank you\"",
		},
		{
			et:         Follow,
			good:       `{"actor":{"username":"follower","url":"https://listenbrainz.org/user/follower"}}`,
			wantRender: "👤 follower started following you",
		},
		{
			et:         Notification,
			good:       `{"actor":{"username":"troi-bot","url":"https://listenbrainz.org/user/troi-bot"},"message":"Your Weekly Jams is ready!"}`,
			wantRender: "🔔 Your Weekly Jams is ready!",
		},
		{
			et:         CbReview,
			good:       `{"actor":{"username":"critic","url":"https://listenbrainz.org/user/critic"},"entity":{"type":"release_group","mbid":"b1392450-e666-3926-a536-22c65f834433","name":"OK Computer"},"review":{"id":"0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a","rating":4}}`,
			wantRender: "📝 critic reviewed OK Computer",
		},
		{
			et:   ListensSync,
			good: `{"subject_id":"spotify","service":{"id":"spotify","name":"Spotify"},"outcome":"action_needed","reason":"token_revoked","url":"https://listenbrainz.org/settings/music-services/details/"}`,
		},
		{
			et:   ListensImport,
			good: `{"subject_id":"1093","service":{"id":"maloja","name":"Maloja"},"outcome":"completed","counts":{"imported":12043,"skipped":17},"url":"https://listenbrainz.org/settings/import/"}`,
		},
		{
			et:   DataExport,
			good: `{"subject_id":"4821","outcome":"completed","expires_at":1768561320,"url":"https://listenbrainz.org/settings/export/"}`,
		},
		{
			et:   ListensDelete,
			good: `{"subject_id":"77310","outcome":"completed"}`,
		},
		{
			et:   AccountStatus,
			good: `{"subject_id":"account","outcome":"paused","url":"https://metabrainz.org/contact"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.et.EventName(), func(t *testing.T) {
			s := compile(t, tc.et)

			if err := validateSchema(t, s, tc.good); err != nil {
				t.Errorf("good payload rejected: %v", err)
			}
			if err := validateSchema(t, s, `{}`); err == nil {
				t.Errorf("empty payload should be rejected by schema")
			}

			lists := false
			for _, ch := range tc.et.AllowedChannels() {
				if ch == "telegram" {
					lists = true
				}
			}
			tr, impl := tc.et.(eventspec.TelegramRenderer)
			if lists && !impl {
				t.Errorf("lists 'telegram' but does not implement TelegramRenderer")
			}
			if impl && strings.TrimSpace(tr.Telegram()) == "" {
				t.Errorf("implements TelegramRenderer but Telegram() is empty")
			}

			if impl {
				if got := mustRender(t, tr.Telegram(), tc.good); got != tc.wantRender {
					t.Errorf("render = %q, want %q", got, tc.wantRender)
				}
			}
		})
	}
}

// TestPersonalRecommendationNoMessage covers the {{with}} branch when message is
// absent — the trailing quote block must be omitted.
func TestPersonalRecommendationNoMessage(t *testing.T) {
	got := mustRender(t, PersonalRecordingRecommendation.Telegram(),
		`{"actor":{"username":"sender","url":"https://listenbrainz.org/user/sender"},"recording":{"type":"recording","name":"Exit Music","artist_name":"Radiohead"}}`)
	want := "💌 sender recommended Exit Music by Radiohead to you"
	if got != want {
		t.Errorf("render = %q, want %q", got, want)
	}
}

func TestRecordingPinNoMessage(t *testing.T) {
	got := mustRender(t, RecordingPin.Telegram(),
		`{"actor":{"username":"pinner","url":"https://listenbrainz.org/user/pinner"},"recording":{"type":"recording","name":"Karma Police","artist_name":"Radiohead"}}`)
	want := "📌 pinner pinned Karma Police by Radiohead"
	if got != want {
		t.Errorf("render = %q, want %q", got, want)
	}
}

func TestThanksNoMessage(t *testing.T) {
	got := mustRender(t, Thanks.Telegram(),
		`{"actor":{"username":"grateful","url":"https://listenbrainz.org/user/grateful"},"recording":{"type":"recording","name":"No Surprises","artist_name":"Radiohead"}}`)
	want := "🙏 grateful thanked you for recommending No Surprises by Radiohead"
	if got != want {
		t.Errorf("render = %q, want %q", got, want)
	}
}

// Entities are shared: every one needs a type and a name, every one but a
// listened recording needs an MBID, and each type takes only its own fields.
func TestSharedEntities(t *testing.T) {
	review := compile(t, CbReview)
	pin := compile(t, RecordingPin)
	const actor = `{"actor":{"username":"u","url":"u"},`
	entity := func(e string) string {
		return actor + `"entity":` + e + `,"review":{"id":"0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a"}}`
	}
	listened := func(r string) string { return actor + `"recording":` + r + `}` }

	good := map[string]string{
		"recording":        entity(`{"type":"recording","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"Teardrop","artist_name":"Massive Attack","release_name":"Mezzanine","album_art_url":"a","url":"u"}`),
		"release group":    entity(`{"type":"release_group","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"Mezzanine","artist_name":"Massive Attack","album_art_url":"a"}`),
		"release":          entity(`{"type":"release","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"Mezzanine","artist_name":"Massive Attack"}`),
		"artist":           entity(`{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"Massive Attack","url":"u"}`),
		"matched listen":   listened(`{"type":"recording","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"Teardrop","artist_name":"Massive Attack"}`),
		"unmatched listen": listened(`{"type":"recording","name":"Teardrop","artist_name":"Massive Attack"}`),
	}
	bad := map[string]string{
		"recording without mbid":    entity(`{"type":"recording","name":"Teardrop","artist_name":"Massive Attack"}`),
		"artist without mbid":       entity(`{"type":"artist","name":"Massive Attack"}`),
		"artist with a cover":       entity(`{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X","album_art_url":"a"}`),
		"album with release name":   entity(`{"type":"release_group","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X","release_name":"Y"}`),
		"unknown type":              entity(`{"type":"label","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X"}`),
		"empty name":                entity(`{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":""}`),
		"mbid not a uuid":           entity(`{"type":"artist","mbid":"m","name":"X"}`),
		"listen mbid not a uuid":    listened(`{"type":"recording","mbid":"m","name":"T","artist_name":"A"}`),
		"rating out of range":       actor + `"entity":{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X"},"review":{"id":"0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a","rating":6}}`,
		"review without id":         actor + `"entity":{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X"},"review":{"rating":4}}`,
		"review id not a uuid":      actor + `"entity":{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X"},"review":{"id":"abc"}}`,
		"review with a url":         actor + `"entity":{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X"},"review":{"id":"0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a","url":"u"}}`,
		"old review entity":         actor + `"entity":{"id":"r","name":"X","type":"review","url":"u"}}`,
		"listen of an artist":       listened(`{"type":"artist","mbid":"8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43","name":"X"}`),
		"listen with old field":     listened(`{"track_name":"Teardrop","artist_name":"Massive Attack"}`),
		"listen with unknown field": listened(`{"type":"recording","name":"T","artist_name":"A","extra":1}`),
	}
	schemaFor := func(payload string) *jsonschema.Schema {
		if strings.Contains(payload, `"recording":`) {
			return pin
		}
		return review
	}
	for name, p := range good {
		if err := validateSchema(t, schemaFor(p), p); err != nil {
			t.Errorf("%s: rejected: %v", name, err)
		}
	}
	for name, p := range bad {
		if err := validateSchema(t, schemaFor(p), p); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Task events share one body; each type only adds which fields it requires.
func TestTaskEvents(t *testing.T) {
	sync := compile(t, ListensSync)
	export := compile(t, DataExport)
	account := compile(t, AccountStatus)
	const spotify = `"subject_id":"spotify","service":{"id":"spotify","name":"Spotify"},"url":"u",`

	good := map[*jsonschema.Schema][]string{
		sync: {
			`{` + spotify + `"outcome":"warning","reason":"token_expiring","expires_at":1768521600}`,
			`{` + spotify + `"outcome":"completed"}`,
			`{` + spotify + `"outcome":"failed","reason":"a_reason_added_later"}`,
		},
		export: {
			`{"subject_id":"4822","outcome":"failed","reason":"internal_error","url":"u"}`,
		},
		account: {
			`{"subject_id":"account","outcome":"unpaused"}`,
		},
	}
	bad := map[string]struct {
		schema  *jsonschema.Schema
		payload string
	}{
		"sync without service":         {sync, `{"subject_id":"spotify","url":"u","outcome":"completed"}`},
		"sync without url":             {sync, `{"subject_id":"spotify","service":{"id":"spotify","name":"Spotify"},"outcome":"completed"}`},
		"export without url":           {export, `{"subject_id":"4821","outcome":"completed"}`},
		"unknown outcome":              {sync, `{` + spotify + `"outcome":"cancelled"}`},
		"reason not a code":            {sync, `{` + spotify + `"outcome":"failed","reason":"Spotify revoked access"}`},
		"negative count":               {sync, `{` + spotify + `"outcome":"completed","counts":{"imported":-1}}`},
		"expires_at as a string":       {export, `{"subject_id":"4821","outcome":"completed","url":"u","expires_at":"2027-01-16"}`},
		"service without name":         {sync, `{"subject_id":"spotify","service":{"id":"spotify"},"url":"u","outcome":"completed"}`},
		"empty subject_id":             {export, `{"subject_id":"","outcome":"completed","url":"u"}`},
		"unknown field":                {export, `{"subject_id":"4821","outcome":"completed","url":"u","message":"m"}`},
		"paused without url":           {account, `{"subject_id":"account","outcome":"paused"}`},
		"account with a task outcome":  {account, `{"subject_id":"account","outcome":"completed"}`},
		"account with another subject": {account, `{"subject_id":"4821","outcome":"unpaused"}`},
		"actor on a system event":      {export, `{"subject_id":"4821","outcome":"completed","url":"u","actor":{"username":"u","url":"u"}}`},
	}
	for s, payloads := range good {
		for _, p := range payloads {
			if err := validateSchema(t, s, p); err != nil {
				t.Errorf("%s: rejected: %v", p, err)
			}
		}
	}
	for name, tc := range bad {
		if err := validateSchema(t, tc.schema, tc.payload); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
