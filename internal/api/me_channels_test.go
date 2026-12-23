package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/go-chi/chi/v5"
	"github.com/metabrainz/synapse/internal/adapter"
	"github.com/metabrainz/synapse/internal/adapter/email"
	"github.com/metabrainz/synapse/internal/api/middleware"
	"github.com/metabrainz/synapse/internal/oauth"
)

type fixedIntrospector struct{}

func (fixedIntrospector) Introspect(context.Context, string) (oauth.Claims, error) {
	return oauth.Claims{ID: "42", Full: true}, nil
}

type noopUsers struct{}

func (noopUsers) Upsert(context.Context, string, string) error { return nil }

// The channels repo is nil, so a request that reached the store would panic.
func TestCreateChannelRejectsEmail(t *testing.T) {
	saved := adapter.Registry
	adapter.Registry = map[adapter.ChannelType]adapter.Adapter{adapter.Email: email.New("http://mail.invalid", nil, nil, nil)}
	t.Cleanup(func() { adapter.Registry = saved })

	r := chi.NewRouter()
	r.Use(middleware.NewUserAuth(fixedIntrospector{}, noopUsers{}))
	huma.Post(humachi.New(r, huma.DefaultConfig("test", "1")), "/v1/me/channels", (&meHandler{}).createChannel)

	req := httptest.NewRequest(http.MethodPost, "/v1/me/channels",
		strings.NewReader(`{"channel_type":"email","config":{"to":"a@example.org"}}`))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "comes from your MetaBrainz account") {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}
}
