package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Permify/permify/internal/snapshot"
	db "github.com/Permify/permify/pkg/database/postgres"
)

// SnapshotRepository is the PostgreSQL implementation of
// snapshot.Repository.
type SnapshotRepository struct {
	database *db.Postgres
}

// NewSnapshotRepository creates a new PostgreSQL snapshot repository.
func NewSnapshotRepository(database *db.Postgres) *SnapshotRepository {
	return &SnapshotRepository{database: database}
}

const snapshotColumns = `id, tenant_id, name, description, kind, created_by, created_at, snap_token, schema_version, tuple_count, attribute_count, checksum, payload`

// PutSnapshot stores a snapshot record.
func (r *SnapshotRepository) PutSnapshot(ctx context.Context, record *snapshot.Record) error {
	_, err := r.database.WritePool.Exec(ctx,
		`INSERT INTO snapshots (`+snapshotColumns+`)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		record.ID, record.TenantID, record.Name, record.Description, record.Kind,
		record.CreatedBy, record.CreatedAt, record.SnapToken, record.SchemaVersion,
		record.TupleCount, record.AttributeCount, record.Checksum, record.Payload,
	)
	return err
}

// GetSnapshot returns a snapshot by id for the tenant.
func (r *SnapshotRepository) GetSnapshot(ctx context.Context, tenantID, id string) (*snapshot.Record, error) {
	row := r.database.ReadPool.QueryRow(ctx,
		`SELECT `+snapshotColumns+` FROM snapshots WHERE tenant_id = $1 AND id = $2`,
		tenantID, id,
	)
	return scanSnapshot(row)
}

// ListSnapshots lists tenant snapshots newest first with optional name filter
// and offset pagination.
func (r *SnapshotRepository) ListSnapshots(ctx context.Context, tenantID, nameContains string, page snapshot.Page) ([]*snapshot.Record, uint32, error) {
	page = page.Normalize()

	where := []string{"tenant_id = $1"}
	args := []any{tenantID}
	if needle := strings.TrimSpace(nameContains); needle != "" {
		args = append(args, "%"+needle+"%")
		where = append(where, fmt.Sprintf("name ILIKE $%d", len(args)))
	}
	whereClause := strings.Join(where, " AND ")

	var total int64
	countQuery := `SELECT COUNT(*) FROM snapshots WHERE ` + whereClause
	if err := r.database.ReadPool.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	args = append(args, page.Size, page.Offset)
	query := `SELECT ` + snapshotColumns + ` FROM snapshots WHERE ` + whereClause +
		` ORDER BY created_at DESC, id DESC LIMIT $` + fmt.Sprint(len(args)-1) + ` OFFSET $` + fmt.Sprint(len(args))
	rows, err := r.database.ReadPool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	records := make([]*snapshot.Record, 0, page.Size)
	for rows.Next() {
		record, err := scanSnapshot(rows)
		if err != nil {
			return nil, 0, err
		}
		records = append(records, record)
	}
	if err = rows.Err(); err != nil {
		return nil, 0, err
	}

	var nextOffset uint32
	if uint64(page.Offset)+uint64(len(records)) < uint64(total) {
		nextOffset = page.Offset + uint32(len(records))
	}
	return records, nextOffset, nil
}

// DeleteSnapshot removes a snapshot record.
func (r *SnapshotRepository) DeleteSnapshot(ctx context.Context, tenantID, id string) error {
	result, err := r.database.WritePool.Exec(ctx,
		`DELETE FROM snapshots WHERE tenant_id = $1 AND id = $2`, tenantID, id)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return snapshot.ErrSnapshotNotFound
	}
	return nil
}

// AppendAuditEvent stores an audit event.
func (r *SnapshotRepository) AppendAuditEvent(ctx context.Context, event *snapshot.AuditRecord) error {
	_, err := r.database.WritePool.Exec(ctx,
		`INSERT INTO audit_events
			(id, tenant_id, event_type, action, actor, created_at, snapshot_id, snapshot_name,
			 status, detail, request_id, safety_snapshot_id)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		event.ID, event.TenantID, event.EventType, event.Action, event.Actor, event.CreatedAt,
		event.SnapshotID, event.SnapshotName, event.Status, event.Detail, event.RequestID, event.SafetySnapshotID,
	)
	return err
}

// ListAuditEvents lists tenant audit events newest first with filters and
// offset pagination.
func (r *SnapshotRepository) ListAuditEvents(ctx context.Context, tenantID string, filter snapshot.AuditFilter, page snapshot.Page) ([]*snapshot.AuditRecord, uint32, error) {
	page = page.Normalize()

	where := []string{"tenant_id = $1"}
	args := []any{tenantID}
	if filter.EventType != "" {
		args = append(args, filter.EventType)
		where = append(where, fmt.Sprintf("event_type = $%d", len(args)))
	}
	if filter.SnapshotID != "" {
		args = append(args, filter.SnapshotID)
		where = append(where, fmt.Sprintf("snapshot_id = $%d", len(args)))
	}
	whereClause := strings.Join(where, " AND ")

	var total int64
	if err := r.database.ReadPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM audit_events WHERE `+whereClause, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	args = append(args, page.Size, page.Offset)
	query := `SELECT id, tenant_id, event_type, action, actor, created_at, snapshot_id, snapshot_name,
	                 status, detail, request_id, safety_snapshot_id
	          FROM audit_events WHERE ` + whereClause +
		` ORDER BY created_at DESC, id DESC LIMIT $` + fmt.Sprint(len(args)-1) + ` OFFSET $` + fmt.Sprint(len(args))
	rows, err := r.database.ReadPool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	events := make([]*snapshot.AuditRecord, 0, page.Size)
	for rows.Next() {
		event := &snapshot.AuditRecord{}
		var createdAt time.Time
		if err = rows.Scan(
			&event.ID, &event.TenantID, &event.EventType, &event.Action, &event.Actor, &createdAt,
			&event.SnapshotID, &event.SnapshotName, &event.Status, &event.Detail, &event.RequestID, &event.SafetySnapshotID,
		); err != nil {
			return nil, 0, err
		}
		event.CreatedAt = createdAt
		events = append(events, event)
	}
	if err = rows.Err(); err != nil {
		return nil, 0, err
	}

	var nextOffset uint32
	if uint64(page.Offset)+uint64(len(events)) < uint64(total) {
		nextOffset = page.Offset + uint32(len(events))
	}
	return events, nextOffset, nil
}

func scanSnapshot(row pgx.Row) (*snapshot.Record, error) {
	record := &snapshot.Record{}
	var createdAt time.Time
	var tupleCount, attributeCount int64
	err := row.Scan(
		&record.ID, &record.TenantID, &record.Name, &record.Description, &record.Kind,
		&record.CreatedBy, &createdAt, &record.SnapToken, &record.SchemaVersion,
		&tupleCount, &attributeCount, &record.Checksum, &record.Payload,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, snapshot.ErrSnapshotNotFound
	}
	if err != nil {
		return nil, err
	}
	record.CreatedAt = createdAt
	record.TupleCount = uint64(tupleCount)
	record.AttributeCount = uint64(attributeCount)
	return record, nil
}

var _ snapshot.Repository = (*SnapshotRepository)(nil)
