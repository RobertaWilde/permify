# Relationship Data Snapshots & Point-in-Time Rollback

Permify now supports immutable point-in-time snapshots of a tenant's
relationship data (relation tuples **and** attributes), compatibility
validation before rollback, exact restore to a snapshot, and an audit trail
for every snapshot/rollback operation. All new endpoints are additive to the
existing `Data` / `Permission` / `Schema` APIs, so existing clients and
call patterns keep working unchanged.

## API

The new `SnapshotService` is exposed over both gRPC (`base.v1.SnapshotService`)
and REST under `/v1/tenants/{tenant_id}/...`.

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/tenants/{tenant_id}/snapshots` | Create a snapshot of the current relationship data |
| `GET` | `/v1/tenants/{tenant_id}/snapshots` | List snapshots (newest first; `page_size`, `continuous_token`, `name_contains`) |
| `GET` | `/v1/tenants/{tenant_id}/snapshots/{snapshot_id}` | Get snapshot metadata |
| `POST` | `/v1/tenants/{tenant_id}/snapshots/{snapshot_id}/validate` | Pre-rollback compatibility check against the current schema (no mutation) |
| `POST` | `/v1/tenants/{tenant_id}/snapshots/{snapshot_id}/rollback` | Restore the exact snapshot state (validates first; audits the result) |
| `GET` | `/v1/tenants/{tenant_id}/audit-events` | List the audit trail (`page_size`, `continuous_token`, `event_type`, `snapshot_id`) |
| `DELETE` | `/v1/tenants/{tenant_id}/snapshots/{snapshot_id}` | Delete a snapshot (audit events are retained) |

Snapshot metadata includes `id`, `tenant_id`, `name`, `description`, `kind`
(`manual` or `pre_rollback`), `created_at`, `created_by`, `snap_token`,
`schema_version`, `tuple_count`, `attribute_count`, and a SHA-256 `checksum`
of the serialized payload.

### Example: the three-mistake recovery

```bash
# 1. Write the schema and the known-good state at time T0, then record checks.
curl -s -X POST localhost:3476/v1/tenants/t1/schemas/write \
  -H 'Content-Type: application/json' \
  -d '{"schema":"entity user {}\nentity document { relation editor @user ... }"}'

# 2. Capture the good point in time.
SNAP=$(curl -s -X POST localhost:3476/v1/tenants/t1/snapshots \
  -H 'Content-Type: application/json' \
  -d '{"name":"known-good","actor":"oncall","request_id":"req-t0"}')
SID=$(echo "$SNAP" | python3 -c 'import sys,json;print(json.load(sys.stdin)["snapshot"]["id"])')

# 3. ... three mistaken data writes happen ...

# 4. Check compatibility with the current schema.
curl -s -X POST localhost:3476/v1/tenants/t1/snapshots/$SID/validate -d '{}'

# 5. Roll back (a pre-rollback safety snapshot is created by default).
curl -s -X POST localhost:3476/v1/tenants/t1/snapshots/$SID/rollback \
  -H 'Content-Type: application/json' \
  -d '{"actor":"oncall","reason":"revert bad edits","request_id":"req-rb-1"}'

# 6. Inspect the audit trail.
curl -s 'localhost:3476/v1/tenants/t1/audit-events?page_size=100'
```

## Semantics

- **Exact restore.** A snapshot stores the full tuple/attribute set as a
  protobuf payload with a checksum. Rollback replaces the tenant's entire
  current relationship set with that payload in one storage operation
  (`DataWriter.ReplaceAll`), so tuples added after the snapshot are removed
  and tuples deleted after the snapshot are restored.
- **Compatibility gate.** Before every rollback the snapshot payload is
  validated against the schema version currently active for the tenant using
  the same tuple/attribute validation as the write path. Missing entity
  types, removed relations, invalid subject references and attribute type
  mismatches are reported as `ERROR` issues. A report with blocking issues
  makes `RollbackSnapshot` fail with `FailedPrecondition` (HTTP 400) and
  leaves the data untouched; the rejection is itself audited. A schema
  version drift with all references still resolvable is reported as a
  `WARNING`.
- **Safety snapshot.** Rollback automatically captures the pre-restore state
  as a `kind=pre_rollback` snapshot (set `create_safety_snapshot: false` to
  opt out), so a rollback can itself be undone.
- **Audit trail.** `snapshot.created`, `snapshot.validation_checked`,
  `snapshot.rollback`, `snapshot.rollback_rejected`,
  `snapshot.rollback_dry_run` and `snapshot.deleted` events are persisted
  per tenant with actor, timestamp, target snapshot, status, request id and a
  JSON detail payload (counts, checksum, new snap token, safety snapshot id,
  validation summary).
- **Authorization consistency.** Check cache keys include the resolved data
  snap token and schema version; rollback returns a fresh head token, so
  post-rollback checks evaluate the restored data and never serve pre-rollback
  cached decisions.
- **Storage backends.** The feature works with the in-memory engine (default)
  and PostgreSQL. PostgreSQL gets new `snapshots` and `audit_events` tables
  via goose migration
  `internal/storage/postgres/migrations/20261205000000_snapshots.sql`; tenant
  deletion cascades to both tables.

## Verification

- Go acceptance tests (in-process, real memory storage + real check engine):
  `go test ./internal/snapshot/... ./internal/servers/... ./internal/storage/memory/...`
  - `TestSnapshotRollbackAfterThreeMistakes`: three mistaken edits, exact
    rollback, all seven authorization probes identical to T0, audit verified.
  - `TestRollbackCompatibilityGate`: schema drift blocks rollback, records a
    rejected audit event, data unchanged; compatible schema restores success.
  - `TestSnapshotListPaginationAndDelete` and
    `TestSnapshotHTTPEndpointsRoundTrip` /
    `TestSnapshotHTTPDeleteAndMissing`.
- Full REST end-to-end against a built server (40 assertions):
  `bash scripts/acceptance/run_e2e.sh`
  (uses `/tmp/permify-snap-accept` or `PERMIFY_BIN=/path/to/permify`;
  override ports with `HTTP_PORT`, `GRPC_PORT`, `DIST_PORT`).
