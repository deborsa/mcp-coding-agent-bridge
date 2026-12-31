-- Keep hashes and target metadata immutable. Bind the old algorithm explicitly.
UPDATE requests SET receipt = json_set(receipt, '$.scheme',
 CASE WHEN json_extract(receipt, '$.target.provider') IN
 ('codex-v2','claude-v1','antigravity-v1') THEN 2 ELSE 1 END);
PRAGMA user_version=6;
