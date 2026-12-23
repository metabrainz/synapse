package email

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/metabrainz/synapse/internal/eventtype/eventview"
)

type transformContext struct {
	TenantID                string
	ToName                  string
	NotificationSettingsURL string
}

var templateIDs = map[string]string{
	"personal_recording_recommendation": "personal-recommendation",
	"follow":                            "follow",
	"recording_pin":                     "recording-pin",
	"recording_recommendation":          "recording-recommendation",
	"cb_review":                         "cb-review",
	"thanks":                            "thanks",
	"notification":                      "notification",
}

// taskEmails are the task results ListenBrainz emailed before Synapse; other outcomes stay in-app.
var taskEmails = map[string]struct {
	templateID string
	outcomes   []string
}{
	"data_export":    {"task", []string{"completed"}},
	"listens_sync":   {"task", []string{"action_needed", "warning"}},
	"account_status": {"account-status", []string{"paused", "unpaused"}},
}

// transformPayload maps a Synapse event type to the mb-mail-service template ID
// and reshapes the nested event payload into the flat params each template expects.
// An empty template ID means the event sends no email.
func transformPayload(eventType string, payload json.RawMessage, ctx transformContext) (string, json.RawMessage, error) {
	if task, ok := taskEmails[eventType]; ok {
		return taskEmail(eventType, task.templateID, task.outcomes, payload, ctx)
	}
	tid, ok := templateIDs[eventType]
	if !ok {
		return "", nil, &permanentTransformError{msg: fmt.Sprintf("no email template for event type %q", eventType)}
	}

	v, err := eventview.Extract(payload)
	if err != nil {
		return "", nil, fmt.Errorf("unmarshal payload: %w", err)
	}

	params := map[string]string{
		"to_name":                   ctx.ToName,
		"from_name":                 v.Actor.Username,
		"notification_settings_url": ctx.NotificationSettingsURL,
	}

	if v.Actor.URL != "" {
		params["from_url"] = v.Actor.URL
	}
	if v.Message != "" {
		params["message"] = v.Message
	}
	if r := v.Recording; r != nil {
		params["track_name"] = r.Name
		params["track_artist"] = r.ArtistName
		params["track_url"] = r.URL
		params["album_art_url"] = r.AlbumArtURL
	}
	if e := v.Entity; e != nil {
		params["entity_name"] = e.Name
	}
	// The cb-review template links entity_url to the review itself.
	if r := v.Review; r != nil {
		params["entity_url"] = "https://critiquebrainz.org/review/" + r.ID
	}

	out, _ := json.Marshal(params)
	return tid, out, nil
}

func taskEmail(eventType, templateID string, outcomes []string, payload json.RawMessage, ctx transformContext) (string, json.RawMessage, error) {
	var t struct {
		Outcome string `json:"outcome"`
		Reason  string `json:"reason"`
		URL     string `json:"url"`
		Service *struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"service"`
		Counts    map[string]int64 `json:"counts"`
		ExpiresAt int64            `json:"expires_at"`
	}
	if err := json.Unmarshal(payload, &t); err != nil {
		return "", nil, fmt.Errorf("unmarshal payload: %w", err)
	}
	if !slices.Contains(outcomes, t.Outcome) {
		return "", nil, nil
	}
	params := map[string]any{
		"to_name":                   ctx.ToName,
		"event_type":                eventType,
		"outcome":                   t.Outcome,
		"reason":                    t.Reason,
		"url":                       t.URL,
		"notification_settings_url": ctx.NotificationSettingsURL,
	}
	if t.Service != nil {
		params["service_id"], params["service_name"] = t.Service.ID, t.Service.Name
	}
	if t.Counts != nil {
		params["counts"] = t.Counts
	}
	if t.ExpiresAt != 0 {
		params["expires_on"] = time.Unix(t.ExpiresAt, 0).UTC().Format("2 January 2006")
	}
	out, _ := json.Marshal(params)
	return templateID, out, nil
}

type permanentTransformError struct{ msg string }

func (e *permanentTransformError) Error() string   { return e.msg }
func (e *permanentTransformError) Permanent() bool { return true }
