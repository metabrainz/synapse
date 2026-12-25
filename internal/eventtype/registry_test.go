package eventtype

import (
	"testing"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

func TestNewRegistryFromKnownTenants(t *testing.T) {
	reg := NewRegistry(KnownTenants) // panics on any misconfiguration

	if !reg.HasTenant("listenbrainz") {
		t.Fatal("expected listenbrainz tenant")
	}
	if !reg.Has("listenbrainz", "recording_pin") {
		t.Error("expected recording_pin event registered")
	}
	if !reg.IsAllowed("listenbrainz", "recording_pin", "telegram") {
		t.Error("recording_pin should allow telegram")
	}
	if reg.IsAllowed("listenbrainz", "recording_pin", "carrier_pigeon") {
		t.Error("recording_pin should not allow carrier_pigeon")
	}
	if got := len(reg.EventTypes("listenbrainz")); got != 12 {
		t.Errorf("EventTypes = %d, want 12", got)
	}
	if _, ok := reg.Lookup("listenbrainz", "recording_pin"); !ok {
		t.Error("Lookup recording_pin failed")
	}
	if _, ok := reg.Lookup("listenbrainz", "nope"); ok {
		t.Error("Lookup of unknown event should fail")
	}
}

func TestValidateRegistryRejectsDuplicateEvent(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("expected panic on duplicate event")
		}
	}()
	dup := append([]eventspec.EventType{}, KnownTenants[0].Events...)
	dup = append(dup, dup[0])
	ValidateRegistry([]Tenant{{ID: "lb", Events: dup}})
}

func TestValidateRegistryRejectsDuplicateTenant(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("expected panic on duplicate tenant")
		}
	}()
	ValidateRegistry([]Tenant{{ID: "x"}, {ID: "x"}})
}

// defaultsEvent is a minimal event type with configurable default channels.
type defaultsEvent []string

func (defaultsEvent) EventName() string { return "follow" }
func (defaultsEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelEmail, eventspec.ChannelInApp}
}
func (defaultsEvent) Schema() []byte              { return []byte(`{}`) }
func (defaultsEvent) SchemaVersion() string       { return "1" }
func (e defaultsEvent) DefaultChannels() []string { return e }

func TestDefaultChannels(t *testing.T) {
	reg := NewRegistry([]Tenant{{ID: "t", Events: []eventspec.EventType{defaultsEvent{eventspec.ChannelEmail}}}})
	if got := reg.DefaultChannels("t", "follow"); len(got) != 1 || got[0] != eventspec.ChannelEmail {
		t.Errorf("DefaultChannels = %v, want [email]", got)
	}
	if got := NewRegistry(KnownTenants).DefaultChannels("listenbrainz", "follow"); got != nil {
		t.Errorf("an event type without DefaultChannels has none, got %v", got)
	}

	for name, defaults := range map[string]defaultsEvent{
		"not allowed":      {"carrier_pigeon"},
		"not subscribable": {eventspec.ChannelInApp},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("expected panic")
				}
			}()
			ValidateRegistry([]Tenant{{ID: "t", Events: []eventspec.EventType{defaults}}})
		})
	}
}
