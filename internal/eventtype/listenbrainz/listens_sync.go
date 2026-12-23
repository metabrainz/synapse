package listenbrainz

import (
	_ "embed"
	"encoding/json"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

//go:embed listens_sync.json
var listensSyncJSON []byte

var listensSyncSchema = withEntities(listensSyncJSON)

type listensSyncEvent struct{}

func (listensSyncEvent) EventName() string { return "listens_sync" }
func (listensSyncEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelInApp, eventspec.ChannelEmail}
}
func (listensSyncEvent) DefaultChannels() []string { return []string{eventspec.ChannelEmail} }
func (listensSyncEvent) SchemaVersion() string     { return "1" }
func (listensSyncEvent) Schema() []byte            { return listensSyncSchema }

func (listensSyncEvent) Email(payload json.RawMessage) (string, map[string]any, bool) {
	return taskEmail("listens_sync", "task", payload, "action_needed", "warning")
}

var ListensSync = listensSyncEvent{}
