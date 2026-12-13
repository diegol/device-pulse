-- Fixture schema per capabilities/runbook-load-simulator/database/schema.md.
-- Runs once on first postgres container init (empty volume only). Does NOT
-- reseed or reset an existing database; see ADR-0002 (explicit seeding).
CREATE SCHEMA runbook_source;

CREATE TABLE runbook_source.runbooks (
    runbook_id TEXT PRIMARY KEY CHECK (btrim(runbook_id) <> ''),
    rule_id TEXT NOT NULL CHECK (btrim(rule_id) <> ''),
    title TEXT NOT NULL CHECK (btrim(title) <> ''),
    content TEXT NOT NULL CHECK (btrim(content) <> ''),
    recommended_actions TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    document_links TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    device_state_conditions JSONB NOT NULL CHECK (
        jsonb_typeof(device_state_conditions) = 'object'
        AND device_state_conditions ? 'all'
        AND jsonb_typeof(device_state_conditions -> 'all') = 'array'),
    alarm_state_conditions JSONB NOT NULL CHECK (
        jsonb_typeof(alarm_state_conditions) = 'object'
        AND alarm_state_conditions ? 'all'
        AND jsonb_typeof(alarm_state_conditions -> 'all') = 'array'),
    alarm_history_conditions JSONB NOT NULL CHECK (
        jsonb_typeof(alarm_history_conditions) = 'object'
        AND alarm_history_conditions ? 'all'
        AND jsonb_typeof(alarm_history_conditions -> 'all') = 'array')
);

CREATE INDEX runbooks_rule_id_idx ON runbook_source.runbooks (rule_id);

-- Dedicated replication user for the connector (separate from the mutation
-- account, per spec boundaries). The password is set by 01-replication-user.sh
-- from RUNBOOK_REPLICATOR_PASSWORD at first init, keeping secrets out of
-- tracked files.
CREATE ROLE runbook_replicator LOGIN REPLICATION;
GRANT CONNECT ON DATABASE runbook_simulator TO runbook_replicator;
GRANT USAGE ON SCHEMA runbook_source TO runbook_replicator;
GRANT SELECT ON runbook_source.runbooks TO runbook_replicator;

-- Explicit stable publication for the fixture table only; the connector is
-- configured with publication.autocreate.mode=disabled so it cannot widen it.
CREATE PUBLICATION runbooks_pub FOR TABLE runbook_source.runbooks;
