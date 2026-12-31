CREATE TABLE thread_grants_v4(
 owner TEXT NOT NULL, provider TEXT NOT NULL, thread TEXT NOT NULL,
 generation INTEGER NOT NULL, approved INTEGER NOT NULL, revoked INTEGER,
 automatic INTEGER NOT NULL DEFAULT 0 CHECK (automatic IN (0,1)),
 PRIMARY KEY(owner,provider,thread)
) STRICT;
INSERT INTO thread_grants_v4(owner,provider,thread,generation,approved,revoked,automatic)
 SELECT owner,'codex-v2',thread,generation,approved,revoked,automatic FROM thread_grants;
DROP TABLE thread_grants;
ALTER TABLE thread_grants_v4 RENAME TO thread_grants;
CREATE TABLE claude_threads(
 owner TEXT NOT NULL, thread TEXT NOT NULL, cwd TEXT NOT NULL,
 model TEXT, effort TEXT, profile TEXT NOT NULL, updated INTEGER NOT NULL,
 PRIMARY KEY(owner,thread)
) STRICT;
PRAGMA user_version=4;
