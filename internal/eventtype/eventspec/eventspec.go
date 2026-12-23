package eventspec

import "encoding/json"

// EventType is the core contract every event must satisfy.
// Adapter-specific capabilities are separate optional interfaces (e.g. TelegramRenderer)
// so that adding a new adapter never requires touching existing event files.
type EventType interface {
	EventName() string
	AllowedChannels() []string
	Schema() []byte
	SchemaVersion() string // reserved for rolling-deploy schema safety; return "1" for now
}

// TelegramRenderer is implemented by events that support Telegram delivery.
// Telegram() must return a non-empty Go template string; ValidateRegistry enforces this.
type TelegramRenderer interface {
	Telegram() string
}

// EmailRenderer is implemented by events that build their own email. ok is false
// when this payload sends no email; fan-out then skips the email channel.
type EmailRenderer interface {
	Email(payload json.RawMessage) (templateID string, params map[string]any, ok bool)
}

// DefaultChanneler is implemented by events that some subscribable channels reach by default.
// A user's own subscription row for the channel always wins; the default applies only without one.
type DefaultChanneler interface {
	DefaultChannels() []string
}

// Channel constants for use in AllowedChannels() returns and registry checks.
const (
	ChannelWebhook  = "webhook"
	ChannelTelegram = "telegram"
	ChannelEmail    = "email"
	ChannelInApp    = "in_app"
)
