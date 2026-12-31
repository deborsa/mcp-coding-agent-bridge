CREATE TABLE thread_grants(
 owner TEXT NOT NULL, thread TEXT NOT NULL, generation INTEGER NOT NULL,
 approved INTEGER NOT NULL, revoked INTEGER, PRIMARY KEY(owner,thread)
) STRICT;
PRAGMA user_version=2;
