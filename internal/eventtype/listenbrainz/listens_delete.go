package listenbrainz

import (
	_ "embed"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

//go:embed listens_delete.json
var listensDeleteJSON []byte

var listensDeleteSchema = withEntities(listensDeleteJSON)

type listensDeleteEvent struct{}

func (listensDeleteEvent) EventName() string { return "listens_delete" }
func (listensDeleteEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelInApp}
}
func (listensDeleteEvent) SchemaVersion() string { return "1" }
func (listensDeleteEvent) Schema() []byte        { return listensDeleteSchema }

var ListensDelete = listensDeleteEvent{}
