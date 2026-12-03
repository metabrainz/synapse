package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

type fakeEvent struct{ name, schema string }

func (f fakeEvent) EventName() string         { return f.name }
func (f fakeEvent) Schema() []byte            { return []byte(f.schema) }
func (f fakeEvent) AllowedChannels() []string { return nil }
func (f fakeEvent) SchemaVersion() string     { return "1" }

func schema(title, recording string) string {
	return `{"title":"` + title + `","type":"object","properties":{"actor":{"$ref":"#/$defs/actor"},"recording":{"$ref":"#/$defs/recording"}},
	"$defs":{"actor":{"title":"Actor","type":"object","properties":{"name":{"type":"string"}}},
	"recording":{"title":"Recording","type":"object","properties":{"` + recording + `":{"type":"string"}}}}}`
}

func definitions(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var doc struct{ Definitions map[string]any }
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	return doc.Definitions
}

func TestEventsBundleSharesIdenticalDefsAndRenamesDifferentOnes(t *testing.T) {
	b, err := eventsBundle("t", []eventspec.EventType{
		fakeEvent{"a", schema("AEvent", "track")},
		fakeEvent{"b", schema("BEvent", "track")},
		fakeEvent{"c", schema("CEvent", "other")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defs := definitions(t, b)
	for _, name := range []string{"Actor", "Recording", "CRecording", "AEvent", "BEvent", "CEvent"} {
		if _, ok := defs[name]; !ok {
			t.Errorf("missing %s in %v", name, defs)
		}
	}
	if len(defs) != 6 {
		t.Errorf("want 6 definitions, got %d", len(defs))
	}
	if !strings.Contains(string(b), `"#/definitions/CRecording"`) {
		t.Error("CEvent does not point at CRecording")
	}
}

func TestEventsBundleRejectsNameClashes(t *testing.T) {
	_, err := eventsBundle("t", []eventspec.EventType{
		fakeEvent{"a", schema("AEvent", "x")},
		fakeEvent{"b", schema("BEvent", "y")},
		fakeEvent{"b2", schema("BEvent", "z")},
	})
	if err == nil {
		t.Fatal("want an error for a rename that is taken again")
	}
	_, err = eventsBundle("t", []eventspec.EventType{fakeEvent{"a", schema("Actor", "x")}})
	if err == nil {
		t.Fatal("want an error for an event titled like a def")
	}
}

func nested(title, actor string) string {
	return `{"title":"` + title + `","type":"object","properties":{"r":{"$ref":"#/$defs/recording"}},
	"$defs":{"actor":{"title":"Actor","type":"object","properties":{"` + actor + `":{"type":"string"}}},
	"recording":{"title":"Recording","type":"object","properties":{"actor":{"$ref":"#/$defs/actor"}}}}}`
}

func TestEventsBundleRejectsSharedDefPointingAtDifferentTypes(t *testing.T) {
	_, err := eventsBundle("t", []eventspec.EventType{
		fakeEvent{"a", nested("AEvent", "x")},
		fakeEvent{"b", nested("BEvent", "y")},
	})
	if err == nil {
		t.Fatal("want an error: Recording is the same text but its actor differs")
	}
	if _, err := eventsBundle("t", []eventspec.EventType{
		fakeEvent{"a", nested("AEvent", "x")},
		fakeEvent{"b", nested("BEvent", "x")},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestEventsBundleRejectsDefTitledLikeAnEarlierEvent(t *testing.T) {
	later := `{"title":"BEvent","type":"object","properties":{"a":{"$ref":"#/$defs/a"}},"$defs":{"a":{"title":"AEvent","type":"object"}}}`
	b, err := eventsBundle("t", []eventspec.EventType{fakeEvent{"a", `{"title":"AEvent","type":"object"}`}, fakeEvent{"b", later}})
	if err != nil {
		t.Fatal(err)
	}
	defs := definitions(t, b)
	if _, ok := defs["BAEvent"]; !ok || len(defs) != 3 {
		t.Errorf("the later def should be renamed, got %v", defs)
	}
}
