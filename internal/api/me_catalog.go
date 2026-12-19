package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"
	"github.com/metabrainz/synapse/internal/api/middleware"
	"github.com/metabrainz/synapse/internal/channel"
)

// GET /v1/me/tenants/{tenant_id}/event-types

type listTenantEventTypesInput struct {
	TenantID string `path:"tenant_id" doc:"Tenant ID"`
}

type eventTypeItem struct {
	Name            string   `json:"name"`
	AllowedChannels []string `json:"allowed_channels"`
	DefaultChannels []string `json:"default_channels" doc:"Channels that are on until the user turns them off"`
}

type listTenantEventTypesOutput struct {
	Body []eventTypeItem
}

func (h *meHandler) listTenantEventTypes(ctx context.Context, input *listTenantEventTypesInput) (*listTenantEventTypesOutput, error) {
	if uid := middleware.UserFromContext(ctx); uid == "" {
		return nil, huma.Error401Unauthorized("unauthenticated")
	}

	eventTypes := h.reg.EventTypes(input.TenantID)
	if eventTypes == nil {
		return nil, huma.Error404NotFound("tenant not found")
	}

	out := make([]eventTypeItem, len(eventTypes))
	for i, et := range eventTypes {
		out[i] = eventTypeItem{
			Name:            et.EventName(),
			AllowedChannels: configurableChannels(et.AllowedChannels()),
			DefaultChannels: configurableChannels(h.reg.DefaultChannels(input.TenantID, et.EventName())),
		}
	}
	return &listTenantEventTypesOutput{Body: out}, nil
}

// configurableChannels drops channels that are on for everyone.
func configurableChannels(allowed []string) []string {
	out := make([]string, 0, len(allowed))
	for _, ch := range allowed {
		if channel.Subscribable(ch) {
			out = append(out, ch)
		}
	}
	return out
}
