package api

import (
	"context"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/metabrainz/synapse/internal/adapter"
	"github.com/metabrainz/synapse/internal/api/middleware"
	"github.com/metabrainz/synapse/internal/channel"
	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
	"github.com/metabrainz/synapse/internal/store/usereventsubs"
)

type channelPreferences struct {
	Available bool            `json:"available" doc:"Whether the user has a channel of this type. Its switches can only be changed when they do."`
	ChannelID *int64          `json:"channel_id" doc:"The user's channel this tenant's events use while this channel is on: the one they assigned, else their oldest of this type. Null for in_app and when they have none."`
	Enabled   bool            `json:"enabled" doc:"Whether anything from this tenant reaches the user on this channel"`
	Events    map[string]bool `json:"events" doc:"Whether each event type reaches the user on this channel, from their own choice or the event type's default"`
}

type tenantPreferencesBody struct {
	Enabled  bool                          `json:"enabled" doc:"Whether anything from this tenant reaches the user's external channels. In-app notifications are not affected."`
	Channels map[string]channelPreferences `json:"channels" doc:"Every channel type the tenant uses that this instance can deliver, keyed by type. in_app is read-only."`
}

type tenantPreferencesOutput struct {
	Body tenantPreferencesBody
}

type tenantPreferencesInput struct {
	TenantID string `path:"tenant_id" doc:"Tenant ID"`
}

// GET /v1/me/tenants/{tenant_id}/preferences

func (h *meHandler) getTenantPreferences(ctx context.Context, input *tenantPreferencesInput) (*tenantPreferencesOutput, error) {
	uid := middleware.UserFromContext(ctx)
	if uid == "" {
		return nil, huma.Error401Unauthorized("unauthenticated")
	}
	if !h.reg.HasTenant(input.TenantID) {
		return nil, errorWithCode(http.StatusNotFound, CodeTenantNotFound, "tenant not found")
	}
	return h.tenantPreferences(ctx, uid, input.TenantID)
}

func (h *meHandler) tenantPreferences(ctx context.Context, uid, tenantID string) (*tenantPreferencesOutput, error) {
	rows, err := h.subscriptions.ListByUserTenant(ctx, uid, tenantID)
	if err != nil {
		return nil, huma.Error500InternalServerError("load preferences failed")
	}
	owned, routed, err := h.channelRoutes(ctx, uid, tenantID)
	if err != nil {
		return nil, huma.Error500InternalServerError("load preferences failed")
	}
	byKey := make(map[[2]string]*usereventsubs.Subscription, len(rows))
	for i := range rows {
		byKey[[2]string{rows[i].EventType, rows[i].ChannelType}] = &rows[i]
	}
	// A missing switch row means on: switches only exist once the user turns something off.
	switchOn := func(eventType, channelType string) bool {
		row := byKey[[2]string{eventType, channelType}]
		return row == nil || row.IsEnabled
	}

	body := tenantPreferencesBody{
		Enabled:  switchOn(usereventsubs.All, usereventsubs.All),
		Channels: map[string]channelPreferences{},
	}
	for _, et := range h.reg.EventTypes(tenantID) {
		name := et.EventName()
		for _, ch := range et.AllowedChannels() {
			if ch == eventspec.ChannelInApp {
				prefs := channelPreferencesFor(body.Channels, ch, true, nil, true)
				prefs.Events[name] = true
				continue
			}
			if !configurableHere(ch) {
				continue
			}
			prefs := channelPreferencesFor(body.Channels, ch, owned[ch], routed[ch], switchOn(usereventsubs.All, ch))
			prefs.Events[name] = usereventsubs.IsOn(byKey[[2]string{name, ch}], h.reg.DefaultChannels(tenantID, name), ch)
		}
	}
	return &tenantPreferencesOutput{Body: body}, nil
}

// configurableHere reports whether users can switch a channel type, which needs it to be subscribable and
// to have a sender running on this instance.
func configurableHere(ch string) bool {
	_, running := adapter.Registry[adapter.ChannelType(ch)]
	return channel.Subscribable(ch) && running
}

func channelPreferencesFor(channels map[string]channelPreferences, ch string, available bool, channelID *int64, enabled bool) channelPreferences {
	prefs, ok := channels[ch]
	if !ok {
		prefs = channelPreferences{Available: available, ChannelID: channelID, Enabled: enabled, Events: map[string]bool{}}
		channels[ch] = prefs
	}
	return prefs
}

// channelRoutes reports which channel types the user has an active channel of, and which channel the
// tenant's events go to per type, by the same rule fan-out uses.
func (h *meHandler) channelRoutes(ctx context.Context, uid, tenantID string) (map[string]bool, map[string]*int64, error) {
	channels, err := h.channels.ListByUser(ctx, uid)
	if err != nil {
		return nil, nil, err
	}
	mappings, err := h.tenantMappings.ListByUser(ctx, uid, tenantID)
	if err != nil {
		return nil, nil, err
	}
	owned, active := map[string]bool{}, map[int64]bool{}
	routed := map[string]*int64{}
	for _, c := range channels {
		if !c.IsActive {
			continue
		}
		owned[c.ChannelType], active[c.ID] = true, true
		if oldest := routed[c.ChannelType]; oldest == nil || c.ID < *oldest {
			routed[c.ChannelType] = &c.ID
		}
	}
	for _, m := range mappings {
		if m.IsEnabled && active[m.UserChannelID] {
			routed[m.ChannelType] = &m.UserChannelID
		} else {
			delete(routed, m.ChannelType)
		}
	}
	return owned, routed, nil
}

// PATCH /v1/me/tenants/{tenant_id}/preferences

type channelPreferencesPatch struct {
	Enabled *bool           `json:"enabled,omitempty" doc:"Turn everything from this tenant on this channel on or off"`
	Events  map[string]bool `json:"events,omitempty" doc:"Turn event types on or off on this channel"`
}

type updateTenantPreferencesInput struct {
	TenantID string `path:"tenant_id" doc:"Tenant ID"`
	Body     struct {
		Enabled  *bool                              `json:"enabled,omitempty" doc:"Turn everything from this tenant on or off"`
		Channels map[string]channelPreferencesPatch `json:"channels,omitempty" doc:"Changes per channel type. Only the given fields change."`
	}
}

func (h *meHandler) updateTenantPreferences(ctx context.Context, input *updateTenantPreferencesInput) (*tenantPreferencesOutput, error) {
	uid := middleware.UserFromContext(ctx)
	if uid == "" {
		return nil, huma.Error401Unauthorized("unauthenticated")
	}
	tenantID := input.TenantID
	if !h.reg.HasTenant(tenantID) {
		return nil, errorWithCode(http.StatusNotFound, CodeTenantNotFound, "tenant not found")
	}
	owned, _, err := h.channelRoutes(ctx, uid, tenantID)
	if err != nil {
		return nil, huma.Error500InternalServerError("update preferences failed")
	}

	row := func(eventType, channelType string, on bool) usereventsubs.Subscription {
		return usereventsubs.Subscription{UserID: uid, TenantID: tenantID, EventType: eventType, ChannelType: channelType, IsEnabled: on}
	}
	var changes []usereventsubs.Subscription
	if input.Body.Enabled != nil {
		changes = append(changes, row(usereventsubs.All, usereventsubs.All, *input.Body.Enabled))
	}
	for ch, patch := range input.Body.Channels {
		if !h.reg.HasChannelType(tenantID, ch) || !configurableHere(ch) {
			return nil, errorWithCode(http.StatusBadRequest, CodeChannelNotConfigurable, "channel "+ch+" can't be configured for this tenant")
		}
		if !owned[ch] {
			return nil, errorWithCode(http.StatusConflict, CodeChannelNotOwned, "no "+ch+" channel to configure; add one first")
		}
		if patch.Enabled != nil {
			changes = append(changes, row(usereventsubs.All, ch, *patch.Enabled))
		}
		for eventType, on := range patch.Events {
			if !h.reg.IsAllowed(tenantID, eventType, ch) {
				return nil, errorWithCode(http.StatusBadRequest, CodeUnknownEventType, "event type "+eventType+" can't be sent on "+ch)
			}
			changes = append(changes, row(eventType, ch, on))
		}
	}
	if err := h.subscriptions.UpsertBatch(ctx, changes); err != nil {
		return nil, huma.Error500InternalServerError("update preferences failed")
	}
	return h.tenantPreferences(ctx, uid, tenantID)
}
