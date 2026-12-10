package api

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/danielgtaylor/huma/v2/humatest"
	"github.com/santhosh-tekuri/jsonschema/v5"

	"github.com/metabrainz/synapse/internal/eventtype"
	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

// The published schemas must accept and reject exactly what ingest validation does.
func TestEventSchemasMatchValidation(t *testing.T) {
	_, api := humatest.New(t)
	reg := eventtype.NewRegistry(eventtype.KnownTenants)
	addEventSchemas(api.OpenAPI(), reg)
	spec, err := json.Marshal(api.OpenAPI())
	if err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	c.Draft = jsonschema.Draft2020
	if err := c.AddResource("openapi.json", bytes.NewReader(spec)); err != nil {
		t.Fatal(err)
	}

	payloads := []string{
		`{}`,
		`{"actor": {"username": "user-a", "url": "https://listenbrainz.org/user/user-a"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "message": "hi"}`,
		`{"actor": {"username": "", "url": "u"}, "message": "hi"}`,
		`{"actor": {"username": "user-a", "url": "u"}, "recording": {"type": "recording", "name": "t", "artist_name": "a"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "recording": {"type": "recording", "mbid": "8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43", "name": "t", "artist_name": "a", "album_art_url": "x"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "recording": {"type": "recording", "name": "t", "artist_name": "a", "extra": 1}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "recording": {"track_name": "t", "artist_name": "a"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "entity": {"type": "artist", "mbid": "8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43", "name": "n"}, "review": {"id": "0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "entity": {"type": "artist", "name": "n"}, "review": {"id": "0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "entity": {"type": "artist", "mbid": "not-a-uuid", "name": "n"}, "review": {"id": "0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a", "rating": 3}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "entity": {"type": "artist", "mbid": "8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43", "name": "n"}, "review": {"id": "abc", "rating": 9}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "entity": {"type": "recording", "mbid": "8e8a594f-2175-3b5b-8ad3-a0e2c2ac6c43", "name": "t", "artist_name": "a"}, "review": {"id": "0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a"}}`,
		`{"actor": {"username": "user-a", "url": "u"}, "entity": {"type": "recording", "name": "t", "artist_name": "a"}, "review": {"id": "0c5e2d3a-4b6f-4c1d-9e8a-7b2f1d3c4e5a"}}`,
	}
	checked := 0
	reg.RangeEvents(func(tenantID string, event eventspec.EventType) {
		name := tenantID + "." + event.EventName()
		published, err := c.Compile("openapi.json#/components/schemas/" + name)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, p := range payloads {
			var v any
			_ = json.Unmarshal([]byte(p), &v)
			want := reg.Validate(tenantID, event.EventName(), json.RawMessage(p)) == nil
			if got := published.Validate(v) == nil; got != want {
				t.Errorf("%s accepts %s: %v, ingest: %v", name, p, got, want)
			}
		}
		checked++
	})
	if checked == 0 {
		t.Fatal("no events checked")
	}
}
