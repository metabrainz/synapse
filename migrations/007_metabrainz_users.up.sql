BEGIN;

CREATE UNIQUE INDEX uq_user_channels_email ON user_channels (user_id)
    WHERE channel_type = 'email';

-- MetaBrainz never reuses a user id, so a deleted id stays here for good and
-- keeps late or replayed webhooks and logins from recreating the user.
CREATE TABLE deleted_users (
    id         TEXT        PRIMARY KEY,
    deleted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMIT;
