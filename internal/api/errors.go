package api

import (
	"net/http"
	"reflect"
	"strconv"

	"github.com/danielgtaylor/huma/v2"
)

// ErrorCode is a stable, machine-readable reason for a failed request, so clients branch on it rather
// than on the detail text, which may change.
type ErrorCode string

const (
	CodeTenantNotFound         ErrorCode = "tenant_not_found"
	CodeChannelNotConfigurable ErrorCode = "channel_not_configurable"
	CodeChannelNotOwned        ErrorCode = "channel_not_owned"
	CodeUnknownEventType       ErrorCode = "unknown_event_type"
)

func (ErrorCode) Schema(_ huma.Registry) *huma.Schema {
	return &huma.Schema{Type: "string", Enum: []any{
		string(CodeTenantNotFound), string(CodeChannelNotConfigurable), string(CodeChannelNotOwned), string(CodeUnknownEventType),
	}}
}

// codedError is an RFC 9457 problem with a code extension member.
type codedError struct {
	huma.ErrorModel
	Code ErrorCode `json:"code" doc:"Machine-readable reason, stable across releases"`
}

func errorWithCode(status int, code ErrorCode, detail string) error {
	return &codedError{
		ErrorModel: huma.ErrorModel{Title: http.StatusText(status), Status: status, Detail: detail},
		Code:       code,
	}
}

// codedErrorResponses documents the given statuses as returning codedError in the OpenAPI spec.
func codedErrorResponses(api huma.API, statuses ...int) map[string]*huma.Response {
	schema := api.OpenAPI().Components.Schemas.Schema(reflect.TypeOf(codedError{}), true, "")
	out := map[string]*huma.Response{}
	for _, s := range statuses {
		out[strconv.Itoa(s)] = &huma.Response{
			Description: http.StatusText(s),
			Content:     map[string]*huma.MediaType{"application/problem+json": {Schema: schema}},
		}
	}
	return out
}
