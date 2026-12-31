CREATE TABLE requests (
    request_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    receipt TEXT NOT NULL,
    state TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0,
    terminal INTEGER NOT NULL DEFAULT 0 CHECK (terminal IN (0, 1)),
    message TEXT,
    result TEXT,
    content_deadline INTEGER,
    UNIQUE (owner_id, idempotency_key)
) STRICT;
CREATE INDEX requests_open ON requests(request_id) WHERE terminal = 0;
PRAGMA user_version = 1;
