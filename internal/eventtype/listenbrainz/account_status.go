package listenbrainz

import (
	_ "embed"
	"encoding/json"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

//go:embed account_status.json
var accountStatusJSON []byte

var accountStatusSchema = withEntities(accountStatusJSON)

type accountStatusEvent struct{}

func (accountStatusEvent) EventName() string { return "account_status" }
func (accountStatusEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelInApp, eventspec.ChannelEmail}
}
func (accountStatusEvent) DefaultChannels() []string { return []string{eventspec.ChannelEmail} }
func (accountStatusEvent) SchemaVersion() string     { return "1" }
func (accountStatusEvent) Schema() []byte            { return accountStatusSchema }

func (accountStatusEvent) Email(payload json.RawMessage) (string, map[string]any, bool) {
	return taskEmail("account_status", "account-status", payload, "paused", "unpaused")
}

var AccountStatus = accountStatusEvent{}
