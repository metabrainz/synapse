package email

import (
	"context"
	"encoding/json"
	"fmt"
	"net/mail"
	"strings"

	"github.com/metabrainz/synapse/internal/fanout"
)

type channelConfig struct {
	To   string `json:"to"`
	Lang string `json:"lang"`
}

type Adapter struct {
	client                     *Client
	tenantFrom                 map[string]string
	tenantNotificationSettings map[string]string
}

func New(baseURL string, tenantFrom, tenantNotificationSettings map[string]string) *Adapter {
	return &Adapter{
		client:                     NewClient(baseURL),
		tenantFrom:                 tenantFrom,
		tenantNotificationSettings: tenantNotificationSettings,
	}
}

func (a *Adapter) MaxAttempts() int { return 5 }

func (a *Adapter) ValidateConfig(config json.RawMessage) error {
	var cfg channelConfig
	if err := json.Unmarshal(config, &cfg); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}
	if !ValidAddress(cfg.To) {
		return fmt.Errorf("to must be a valid email address")
	}
	return nil
}

func ValidAddress(address string) bool { return strings.Contains(address, "@") }

func (a *Adapter) Deliver(ctx context.Context, msg fanout.WorkerMessage) error {
	var cfg channelConfig
	if err := json.Unmarshal(msg.ChannelConfig, &cfg); err != nil {
		return fmt.Errorf("email: invalid channel config: %w", err)
	}

	from := a.tenantFrom[msg.TenantID]
	if from == "" {
		return &permanentTransformError{msg: fmt.Sprintf("no email_from configured for tenant %q", msg.TenantID)}
	}
	messageID, err := messageID(from, msg.DeliveryID)
	if err != nil {
		return &permanentTransformError{msg: fmt.Sprintf("email_from for tenant %q: %v", msg.TenantID, err)}
	}
	lang := cfg.Lang
	if lang == "" {
		lang = "en"
	}

	templateID, params, err := transformPayload(msg.EventType, msg.Payload, transformContext{
		TenantID:                msg.TenantID,
		ToName:                  msg.Username,
		NotificationSettingsURL: a.tenantNotificationSettings[msg.TenantID],
	})
	if err != nil {
		return fmt.Errorf("email: transform payload: %w", err)
	}
	if templateID == "" {
		return nil
	}

	return a.client.SendSingle(ctx, SendRequest{
		TemplateID: templateID,
		From:       from,
		To:         cfg.To,
		Lang:       lang,
		Params:     params,
		MessageID:  messageID,
	})
}

// messageID names the email after its delivery, on the sender's domain. Without one, mb-mail-service makes
// up an id on "localhost", which spam filters count against the email. A retry reuses the id, so a mailbox
// that already has the email can tell the copy is the same message.
func messageID(from string, deliveryID int64) (string, error) {
	addr, err := mail.ParseAddress(from)
	if err != nil {
		return "", err
	}
	_, domain, _ := strings.Cut(addr.Address, "@")
	return fmt.Sprintf("<synapse.delivery.%d@%s>", deliveryID, domain), nil
}
