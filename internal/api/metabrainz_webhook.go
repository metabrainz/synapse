package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/metabrainz/synapse/internal/accounts"
	"github.com/metabrainz/synapse/internal/adapter/email"
)

// metabrainzWebhook receives user changes from metabrainz.org, sent by
// metabrainz/model/webhook_delivery.py.
type metabrainzWebhook struct {
	secret   []byte
	accounts *accounts.Accounts
}

// metabrainzUserFields holds the new values of the fields a user.updated
// event changed; nil means unchanged.
type metabrainzUserFields struct {
	Name  *string `json:"name"`
	Email *string `json:"email"`
}

type metabrainzPayload struct {
	UserID int64 `json:"user_id"`
	// Name is the username in user.created.
	Name string `json:"name"`
	// New is the changed fields in user.updated.
	New metabrainzUserFields `json:"new"`
	// UpdatedAt is when MetaBrainz confirmed an email change.
	UpdatedAt time.Time `json:"updated_at"`
}

// badPayloadError is answered with 400; any other error is ours and gets 500.
type badPayloadError string

func (e badPayloadError) Error() string { return string(e) }

func validSignature(secret, body []byte, header string) bool {
	got, ok := strings.CutPrefix(header, "sha256=")
	if !ok {
		return false
	}
	sig, err := hex.DecodeString(got)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return hmac.Equal(sig, mac.Sum(nil))
}

func (h *metabrainzWebhook) handle(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	event := r.Header.Get("X-MetaBrainz-Event")
	delivery := r.Header.Get("X-MetaBrainz-Delivery")

	body, err := io.ReadAll(r.Body)
	if err != nil {
		slog.WarnContext(ctx, "metabrainz webhook: unreadable body", "event", event, "delivery", delivery, "err", err)
		writeError(w, http.StatusBadRequest, "unreadable body")
		return
	}
	if !validSignature(h.secret, body, r.Header.Get("X-MetaBrainz-Signature-256")) {
		slog.WarnContext(ctx, "metabrainz webhook: invalid signature", "event", event, "delivery", delivery)
		writeError(w, http.StatusUnauthorized, "invalid signature")
		return
	}

	switch event {
	case "user.created", "user.updated", "user.deleted":
	default:
		slog.InfoContext(ctx, "metabrainz webhook: ignoring unknown event", "event", event, "delivery", delivery)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if err := h.apply(ctx, event, body); err != nil {
		var bad badPayloadError
		if errors.As(err, &bad) {
			// The sender retries every non-2xx, 4xx included, so this costs
			// retries; a 2xx would instead record a change we never applied
			// as delivered in MetaBrainz's delivery log.
			slog.WarnContext(ctx, "metabrainz webhook: bad payload", "event", event, "delivery", delivery, "err", err)
			writeError(w, http.StatusBadRequest, bad.Error())
			return
		}
		slog.ErrorContext(ctx, "metabrainz webhook", "event", event, "delivery", delivery, "err", err)
		writeError(w, http.StatusInternalServerError, "applying the event failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *metabrainzWebhook) apply(ctx context.Context, event string, body []byte) error {
	var p metabrainzPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return badPayloadError("invalid JSON payload")
	}
	if p.UserID <= 0 {
		return badPayloadError("user_id must be a positive integer")
	}
	userID := strconv.FormatInt(p.UserID, 10)

	switch event {
	case "user.created":
		if p.Name == "" {
			return badPayloadError("name must be a non-empty string")
		}
		return h.accounts.Created(ctx, userID, p.Name)
	case "user.updated":
		return h.updated(ctx, userID, p)
	case "user.deleted":
		return h.accounts.Deleted(ctx, userID)
	}
	return nil
}

// updated applies both changes when one event carries a new name and email.
func (h *metabrainzWebhook) updated(ctx context.Context, userID string, p metabrainzPayload) error {
	name, address := p.New.Name, p.New.Email
	if name != nil && *name == "" {
		return badPayloadError("new.name must be a non-empty string")
	}
	if address != nil {
		if !email.ValidAddress(*address) {
			return badPayloadError("new.email must be an email address")
		}
		if p.UpdatedAt.IsZero() {
			return badPayloadError("updated_at is required with an email change")
		}
		username := ""
		if name != nil {
			username = *name
		}
		if err := h.accounts.EmailConfirmed(ctx, userID, username, *address, p.UpdatedAt); err != nil {
			return err
		}
	}
	if name != nil {
		return h.accounts.Renamed(ctx, userID, *name)
	}
	return nil
}
