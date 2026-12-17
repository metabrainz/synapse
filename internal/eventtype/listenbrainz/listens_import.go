package listenbrainz

import (
	_ "embed"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

//go:embed listens_import.json
var listensImportJSON []byte

var listensImportSchema = withEntities(listensImportJSON)

type listensImportEvent struct{}

func (listensImportEvent) EventName() string { return "listens_import" }
func (listensImportEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelInApp}
}
func (listensImportEvent) SchemaVersion() string { return "1" }
func (listensImportEvent) Schema() []byte        { return listensImportSchema }

var ListensImport = listensImportEvent{}
