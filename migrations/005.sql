CREATE TABLE agent_threads(
 owner TEXT NOT NULL, provider TEXT NOT NULL, thread TEXT NOT NULL,
 cwd TEXT NOT NULL, model TEXT, effort TEXT, profile TEXT NOT NULL,
 updated INTEGER NOT NULL,
 PRIMARY KEY(owner,provider,thread)
) STRICT;
INSERT INTO agent_threads(owner,provider,thread,cwd,model,effort,profile,updated)
 SELECT owner,'claude-v1',thread,cwd,model,effort,profile,updated FROM claude_threads;
DROP TABLE claude_threads;
PRAGMA user_version=5;
