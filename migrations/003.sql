ALTER TABLE thread_grants ADD COLUMN automatic INTEGER NOT NULL DEFAULT 0 CHECK (automatic IN (0,1));
PRAGMA user_version=3;
