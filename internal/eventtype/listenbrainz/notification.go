package listenbrainz

import (
	_ "embed"

	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
)

//go:embed notification.json
var notificationJSON []byte

var notificationSchema = withEntities(notificationJSON)

type notificationEvent struct{}

func (notificationEvent) EventName() string { return "notification" }
func (notificationEvent) AllowedChannels() []string {
	return []string{eventspec.ChannelWebhook, eventspec.ChannelTelegram, eventspec.ChannelEmail, eventspec.ChannelInApp}
}
func (notificationEvent) SchemaVersion() string { return "1" }
func (notificationEvent) Schema() []byte        { return notificationSchema }
func (notificationEvent) Telegram() string {
	return `🔔 {{str .Payload "message"}}`
}

var Notification = notificationEvent{}
