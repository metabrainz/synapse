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
	if !reg.Has("listenbrainz", "listen") {
		t.Error("expected listen event registered")
	}
	if !reg.IsAllowed("listenbrainz", "listen", "telegram") {
		t.Error("listen should allow telegram")
	}
	if reg.IsAllowed("listenbrainz", "listen", "carrier_pigeon") {
		t.Error("listen should not allow carrier_pigeon")
	}
	if got := len(reg.EventTypes("listenbrainz")); got != 13 {
		t.Errorf("EventTypes = %d, want 13", got)
	}
	if _, ok := reg.Lookup("listenbrainz", "listen"); !ok {
		t.Error("Lookup listen failed")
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

// Fan-out doesn't deliver default channels yet, so no real event type may declare one.
// Remove this once it does.
func TestNoKnownEventTypeHasDefaults(t *testing.T) {
	reg := NewRegistry(KnownTenants)
	for _, tenant := range KnownTenants {
		for _, et := range tenant.Events {
			if got := reg.DefaultChannels(tenant.ID, et.EventName()); len(got) > 0 {
				t.Errorf("%s/%s declares defaults %v before fan-out delivers them", tenant.ID, et.EventName(), got)
			}
		}
	}
}
