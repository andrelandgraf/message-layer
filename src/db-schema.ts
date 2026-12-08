export const CORE_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS organizations (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS actors (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  type TEXT NOT NULL CHECK (type IN ('human', 'agent', 'app')),
  display_name TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (org_id) REFERENCES organizations(id)
);

CREATE TABLE IF NOT EXISTS memberships (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  channel_id TEXT,
  role TEXT NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL,
  UNIQUE (org_id, actor_id, channel_id)
);

CREATE TABLE IF NOT EXISTS channels (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  name TEXT NOT NULL,
  visibility TEXT NOT NULL DEFAULT 'private' CHECK (visibility IN ('private','public')),
  created_by_actor_id TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS threads (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  channel_id TEXT NOT NULL,
  parent_message_id TEXT NOT NULL,
  visibility TEXT NOT NULL DEFAULT 'private' CHECK (visibility IN ('private','public')),
  created_by_actor_id TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_counters (
  stream_id TEXT PRIMARY KEY,
  next_seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  stream_id TEXT NOT NULL,
  stream_type TEXT NOT NULL CHECK (stream_type IN ('channel', 'thread')),
  actor_id TEXT NOT NULL,
  stream_seq INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL,
  created_at TEXT NOT NULL,
  redacted INTEGER NOT NULL DEFAULT 0,
  redacted_at TEXT,
  redacted_by_actor_id TEXT,
  redaction_reason TEXT,
  UNIQUE (org_id, stream_id, actor_id, idempotency_key),
  UNIQUE (stream_id, stream_seq)
);

CREATE TABLE IF NOT EXISTS message_parts (
  id TEXT PRIMARY KEY,
  message_id TEXT NOT NULL,
  part_index INTEGER NOT NULL,
  part_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  UNIQUE (message_id, part_index)
);

CREATE TABLE IF NOT EXISTS message_targets (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  message_id TEXT NOT NULL,
  stream_id TEXT NOT NULL,
  part_index INTEGER NOT NULL,
  target_kind TEXT NOT NULL CHECK (target_kind IN ('mention', 'command')),
  target_actor_id TEXT,
  command_id TEXT,
  command_name TEXT,
  UNIQUE (message_id, part_index, target_kind)
);

CREATE TABLE IF NOT EXISTS cursors (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  stream_id TEXT NOT NULL,
  last_seen_seq INTEGER NOT NULL,
  last_ack_seq INTEGER NOT NULL,
  updated_at TEXT NOT NULL,
  UNIQUE (org_id, actor_id, stream_id)
);

CREATE TABLE IF NOT EXISTS grants (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  resource_type TEXT NOT NULL,
  resource_id TEXT,
  capability TEXT NOT NULL,
  expires_at TEXT,
  constraints_json TEXT NOT NULL DEFAULT '{}',
  max_uses INTEGER,
  uses_count INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1,
  created_by_actor_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  revoked_at TEXT,
  revoked_by_actor_id TEXT,
  revocation_reason TEXT
);

CREATE TABLE IF NOT EXISTS permission_requests (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  action TEXT NOT NULL,
  resource_type TEXT NOT NULL,
  resource_id TEXT,
  status TEXT NOT NULL CHECK (status IN ('open', 'approved', 'denied')),
  request_context_json TEXT NOT NULL DEFAULT '{}',
  resolution_notes TEXT,
  resolver_actor_id TEXT,
  grant_id TEXT,
  created_at TEXT NOT NULL,
  resolved_at TEXT
);

CREATE TABLE IF NOT EXISTS clients (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  endpoint TEXT NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS artifacts (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  stream_id TEXT NOT NULL,
  stream_type TEXT NOT NULL CHECK (stream_type IN ('channel', 'thread')),
  storage_kind TEXT NOT NULL,
  storage_key TEXT NOT NULL,
  filename TEXT NOT NULL,
  content_type TEXT NOT NULL,
  size INTEGER NOT NULL,
  sha256 TEXT NOT NULL,
  created_by_actor_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  deleted INTEGER NOT NULL DEFAULT 0,
  deleted_at TEXT,
  deleted_by_actor_id TEXT
);

CREATE TABLE IF NOT EXISTS events (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL,
  stream_id TEXT,
  event_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  stream_seq INTEGER,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
  audit_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  id TEXT NOT NULL UNIQUE,
  org_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  prev_hash TEXT,
  event_hash TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS registered_commands (
  id                    TEXT PRIMARY KEY,
  org_id                TEXT NOT NULL,
  channel_id            TEXT,
  name                  TEXT NOT NULL,
  owner_actor_id        TEXT NOT NULL,
  description           TEXT,
  args_schema_json      TEXT NOT NULL DEFAULT '{}',
  status                TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','active','disabled')),
  permission_request_id TEXT,
  created_at            TEXT NOT NULL,
  FOREIGN KEY (org_id) REFERENCES organizations(id),
  FOREIGN KEY (owner_actor_id) REFERENCES actors(id)
);

ALTER TABLE registered_commands
  DROP CONSTRAINT IF EXISTS registered_commands_org_id_channel_id_owner_actor_id_name_key;

CREATE UNIQUE INDEX IF NOT EXISTS idx_registered_commands_active_unique
  ON registered_commands(org_id, COALESCE(channel_id, ''), owner_actor_id, name)
  WHERE status IN ('pending', 'active');

CREATE INDEX IF NOT EXISTS idx_messages_stream ON messages(stream_id, stream_seq);
CREATE INDEX IF NOT EXISTS idx_messages_org_created ON messages(org_id, created_at, id);
CREATE INDEX IF NOT EXISTS idx_message_targets_actor ON message_targets(org_id, target_actor_id, target_kind, message_id);
CREATE INDEX IF NOT EXISTS idx_message_targets_command ON message_targets(org_id, command_name, message_id);
CREATE INDEX IF NOT EXISTS idx_events_stream ON events(stream_id, stream_seq);
CREATE INDEX IF NOT EXISTS idx_events_org ON events(org_id, created_at);
CREATE INDEX IF NOT EXISTS idx_audit_org ON audit_events(org_id, audit_seq);
CREATE INDEX IF NOT EXISTS idx_memberships_actor ON memberships(org_id, actor_id);
CREATE INDEX IF NOT EXISTS idx_memberships_channel ON memberships(org_id, channel_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_stream ON artifacts(org_id, stream_id);
CREATE INDEX IF NOT EXISTS idx_grants_lookup ON grants(org_id, actor_id, capability, resource_type, active);
CREATE INDEX IF NOT EXISTS idx_commands_lookup ON registered_commands(org_id, channel_id, name, status);

INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name)
SELECT mp.id || ':mention',
       m.org_id,
       mp.message_id,
       m.stream_id,
       mp.part_index,
       'mention',
       NULLIF(TRIM((mp.payload_json::jsonb)->>'actorId'), ''),
       NULL,
       NULL
FROM message_parts mp
INNER JOIN messages m ON m.id = mp.message_id
WHERE mp.part_type = 'mention'
  AND NULLIF(TRIM((mp.payload_json::jsonb)->>'actorId'), '') IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM message_targets mt
    WHERE mt.message_id = mp.message_id AND mt.part_index = mp.part_index AND mt.target_kind = 'mention'
  )
ON CONFLICT (message_id, part_index, target_kind) DO NOTHING;

INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name)
SELECT mp.id || ':command',
       m.org_id,
       mp.message_id,
       m.stream_id,
       mp.part_index,
       'command',
       NULLIF((e.payload_json::jsonb)->>'ownerActorId', ''),
       NULLIF((e.payload_json::jsonb)->>'commandId', ''),
       CASE
         WHEN POSITION(':' IN TRIM((mp.payload_json::jsonb)->>'command')) > 1
           THEN NULLIF(TRIM(SUBSTRING(TRIM((mp.payload_json::jsonb)->>'command') FROM POSITION(':' IN TRIM((mp.payload_json::jsonb)->>'command')) + 1)), '')
         ELSE NULLIF(TRIM((mp.payload_json::jsonb)->>'command'), '')
       END
FROM message_parts mp
INNER JOIN messages m ON m.id = mp.message_id
LEFT JOIN events e
  ON e.stream_id = m.stream_id
 AND e.stream_seq = m.stream_seq
 AND e.org_id = m.org_id
 AND e.event_type = 'command.invoked'
 AND ((e.payload_json::jsonb)->>'partIndex')::integer = mp.part_index
WHERE mp.part_type = 'command'
  AND CASE
        WHEN POSITION(':' IN TRIM((mp.payload_json::jsonb)->>'command')) > 1
          THEN NULLIF(TRIM(SUBSTRING(TRIM((mp.payload_json::jsonb)->>'command') FROM POSITION(':' IN TRIM((mp.payload_json::jsonb)->>'command')) + 1)), '')
        ELSE NULLIF(TRIM((mp.payload_json::jsonb)->>'command'), '')
      END IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM message_targets mt
    WHERE mt.message_id = mp.message_id AND mt.part_index = mp.part_index AND mt.target_kind = 'command'
  )
ON CONFLICT (message_id, part_index, target_kind) DO NOTHING;
`;
