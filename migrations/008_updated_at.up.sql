BEGIN;

-- When each row was created and last changed, e.g. to show when a user opted out of an email or to
-- measure how long after MetaBrainz confirmed an email Synapse wrote it. A constant default adds the
-- column without rewriting the table, so rows from before this migration show the migration time.
ALTER TABLE users                       ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE user_channels               ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE user_event_subscriptions    ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE user_tenant_channel_mapping ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                                        ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE user_preferences            ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                                        ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

-- Set here rather than in each query so no writer can forget it. An update that changes nothing
-- keeps the old time.
CREATE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    IF ROW(NEW.*) IS DISTINCT FROM ROW(OLD.*) THEN
        NEW.updated_at := NOW();
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_users_updated_at BEFORE UPDATE ON users
FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_user_channels_updated_at BEFORE UPDATE ON user_channels
FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_user_event_subscriptions_updated_at BEFORE UPDATE ON user_event_subscriptions
FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_user_tenant_channel_mapping_updated_at BEFORE UPDATE ON user_tenant_channel_mapping
FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_user_preferences_updated_at BEFORE UPDATE ON user_preferences
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

COMMIT;
