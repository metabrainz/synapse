package listenbrainz

import (
	_ "embed"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

//go:embed data_export.json
var dataExportJSON []byte

var dataExportSchema = withEntities(dataExportJSON)

type dataExportEvent struct{}

func (dataExportEvent) EventName() string { return "data_export" }
func (dataExportEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelInApp, eventspec.ChannelEmail}
}
func (dataExportEvent) DefaultChannels() []string { return []string{eventspec.ChannelEmail} }
func (dataExportEvent) SchemaVersion() string     { return "1" }
func (dataExportEvent) Schema() []byte            { return dataExportSchema }

var DataExport = dataExportEvent{}
