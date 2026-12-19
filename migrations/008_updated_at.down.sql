BEGIN;

DROP TRIGGER IF EXISTS trg_users_updated_at ON users;
DROP TRIGGER IF EXISTS trg_user_channels_updated_at ON user_channels;
DROP TRIGGER IF EXISTS trg_user_event_subscriptions_updated_at ON user_event_subscriptions;
DROP TRIGGER IF EXISTS trg_user_tenant_channel_mapping_updated_at ON user_tenant_channel_mapping;
DROP TRIGGER IF EXISTS trg_user_preferences_updated_at ON user_preferences;
DROP FUNCTION IF EXISTS set_updated_at();

ALTER TABLE users                       DROP COLUMN IF EXISTS updated_at;
ALTER TABLE user_channels               DROP COLUMN IF EXISTS updated_at;
ALTER TABLE user_event_subscriptions    DROP COLUMN IF EXISTS updated_at;
ALTER TABLE user_tenant_channel_mapping DROP COLUMN IF EXISTS created_at, DROP COLUMN IF EXISTS updated_at;
ALTER TABLE user_preferences            DROP COLUMN IF EXISTS created_at, DROP COLUMN IF EXISTS updated_at;

COMMIT;
