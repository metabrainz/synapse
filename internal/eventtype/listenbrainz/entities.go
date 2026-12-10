package listenbrainz

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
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
