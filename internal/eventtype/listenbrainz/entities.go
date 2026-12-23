package listenbrainz

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

//go:embed entities.json
var entitiesJSON []byte

var sharedDefs = func() map[string]json.RawMessage {
	var doc struct {
		Defs map[string]json.RawMessage `json:"$defs"`
	}
	if err := json.Unmarshal(entitiesJSON, &doc); err != nil {
		panic(fmt.Sprintf("listenbrainz: entities.json: %v", err))
	}
	return doc.Defs
}()

// withEntities adds the shared definitions an event's schema refers to, and those
// they refer to, so every reader of the schema still gets one self-contained document.
func withEntities(schema []byte) []byte {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(schema, &doc); err != nil {
		panic(fmt.Sprintf("listenbrainz: event schema: %v", err))
	}
	defs := map[string]json.RawMessage{}
	if raw, ok := doc["$defs"]; ok {
		if err := json.Unmarshal(raw, &defs); err != nil {
			panic(fmt.Sprintf("listenbrainz: event $defs: %v", err))
		}
	}
	for name := range defs {
		if _, ok := sharedDefs[name]; ok {
			panic(fmt.Sprintf("listenbrainz: $defs/%s is shared; use the one in entities.json", name))
		}
	}
	pending := refs(schema)
	for len(pending) > 0 {
		name := pending[0]
		pending = pending[1:]
		if _, ok := defs[name]; ok {
			continue
		}
		def, ok := sharedDefs[name]
		if !ok {
			panic(fmt.Sprintf("listenbrainz: $defs/%s is defined nowhere", name))
		}
		defs[name] = def
		pending = append(pending, refs(def)...)
	}
	merged, err := json.Marshal(defs)
	if err != nil {
		panic(err)
	}
	doc["$defs"] = merged
	out, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return out
}

// refs lists the $defs names a schema refers to.
func refs(schema []byte) []string {
	var names []string
	for _, part := range strings.Split(string(schema), `"#/$defs/`)[1:] {
		names = append(names, part[:strings.IndexAny(part, `"/`)])
	}
	return names
}

// taskEmail emails only the outcomes ListenBrainz emailed before Synapse; the rest stay in-app.
func taskEmail(eventType, templateID string, payload json.RawMessage, emailed ...string) (string, map[string]any, bool) {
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
	if json.Unmarshal(payload, &t) != nil || !slices.Contains(emailed, t.Outcome) {
		return "", nil, false
	}
	params := map[string]any{"event_type": eventType, "outcome": t.Outcome, "reason": t.Reason, "url": t.URL}
	if t.Service != nil {
		params["service_id"], params["service_name"] = t.Service.ID, t.Service.Name
	}
	if t.Counts != nil {
		params["counts"] = t.Counts
	}
	if t.ExpiresAt != 0 {
		// shortcut: English dates; format per language in mb-mail-service once emails have a language.
		params["expires_on"] = time.Unix(t.ExpiresAt, 0).UTC().Format("2 January 2006")
	}
	return templateID, params, true
}
