-- +goose Up
-- Point-in-time relationship data snapshots and the rollback audit trail.
CREATE TABLE IF NOT EXISTS snapshots (
    id              VARCHAR PRIMARY KEY,
    tenant_id       VARCHAR NOT NULL,
    name            VARCHAR NOT NULL DEFAULT '',
    description     VARCHAR NOT NULL DEFAULT '',
    kind            VARCHAR NOT NULL DEFAULT 'manual',
    created_by      VARCHAR NOT NULL DEFAULT '',
    created_at      TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    snap_token      VARCHAR NOT NULL DEFAULT '',
    schema_version  VARCHAR NOT NULL DEFAULT '',
    tuple_count     BIGINT  NOT NULL DEFAULT 0,
    attribute_count BIGINT  NOT NULL DEFAULT 0,
    checksum        VARCHAR NOT NULL DEFAULT '',
    payload         BYTEA   NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_snapshots_tenant_created
    ON snapshots (tenant_id, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS audit_events (
    id                 VARCHAR PRIMARY KEY,
    tenant_id          VARCHAR NOT NULL,
    event_type         VARCHAR NOT NULL,
    action             VARCHAR NOT NULL DEFAULT '',
    actor              VARCHAR NOT NULL DEFAULT '',
    created_at         TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    snapshot_id        VARCHAR NOT NULL DEFAULT '',
    snapshot_name      VARCHAR NOT NULL DEFAULT '',
    status             VARCHAR NOT NULL DEFAULT '',
    detail             TEXT    NOT NULL DEFAULT '',
    request_id         VARCHAR NOT NULL DEFAULT '',
    safety_snapshot_id VARCHAR NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_audit_events_tenant_created
    ON audit_events (tenant_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_tenant_snapshot
    ON audit_events (tenant_id, snapshot_id);
CREATE INDEX IF NOT EXISTS idx_audit_events_tenant_type
    ON audit_events (tenant_id, event_type);

-- +goose Down
DROP TABLE IF EXISTS audit_events;
DROP TABLE IF EXISTS snapshots;
