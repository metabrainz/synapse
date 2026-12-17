BEGIN;

DROP TABLE IF EXISTS deleted_users;

DROP INDEX IF EXISTS uq_user_channels_email;

COMMIT;
