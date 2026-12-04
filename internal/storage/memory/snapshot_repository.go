package memory

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/Permify/permify/internal/snapshot"
	"github.com/Permify/permify/internal/storage/memory/constants"
	db "github.com/Permify/permify/pkg/database/memory"
	base "github.com/Permify/permify/pkg/pb/base/v1"
)

var errSnapshotTypeConversion = errors.New(base.ErrorCode_ERROR_CODE_TYPE_CONVERSATION.String())

// SnapshotRepository is the in-memory implementation of
// snapshot.Repository backed by the same go-memdb instance as the
// relationship data.
type SnapshotRepository struct {
	database *db.Memory
}

// NewSnapshotRepository creates a new in-memory snapshot repository.
func NewSnapshotRepository(database *db.Memory) *SnapshotRepository {
	return &SnapshotRepository{database: database}
}

// PutSnapshot stores a snapshot record.
func (r *SnapshotRepository) PutSnapshot(_ context.Context, record *snapshot.Record) error {
	txn := r.database.DB.Txn(true)
	defer txn.Abort()
	if err := txn.Insert(constants.SnapshotsTable, *record); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

// GetSnapshot returns a snapshot by id for the tenant.
func (r *SnapshotRepository) GetSnapshot(_ context.Context, tenantID, id string) (*snapshot.Record, error) {
	txn := r.database.DB.Txn(false)
	defer txn.Abort()
	raw, err := txn.First(constants.SnapshotsTable, "id", tenantID, id)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, snapshot.ErrSnapshotNotFound
	}
	record, ok := raw.(snapshot.Record)
	if !ok {
		return nil, errSnapshotTypeConversion
	}
	return &record, nil
}

// ListSnapshots lists tenant snapshots newest first with optional name filter
// and offset pagination.
func (r *SnapshotRepository) ListSnapshots(_ context.Context, tenantID, nameContains string, page snapshot.Page) ([]*snapshot.Record, uint32, error) {
	txn := r.database.DB.Txn(false)
	defer txn.Abort()

	result, err := txn.Get(constants.SnapshotsTable, "tenant", tenantID)
	if err != nil {
		return nil, 0, err
	}

	records := make([]snapshot.Record, 0)
	needle := strings.ToLower(strings.TrimSpace(nameContains))
	for obj := result.Next(); obj != nil; obj = result.Next() {
		record, ok := obj.(snapshot.Record)
		if !ok {
			return nil, 0, errSnapshotTypeConversion
		}
		if needle != "" && !strings.Contains(strings.ToLower(record.Name), needle) {
			continue
		}
		records = append(records, record)
	}

	sort.Slice(records, func(i, j int) bool {
		if records[i].CreatedAt.Equal(records[j].CreatedAt) {
			return records[i].ID > records[j].ID
		}
		return records[i].CreatedAt.After(records[j].CreatedAt)
	})

	page = page.Normalize()
	total := uint32(len(records))
	if page.Offset >= total {
		return []*snapshot.Record{}, 0, nil
	}
	end := page.Offset + page.Size
	if end > total {
		end = total
	}
	pageRecords := records[page.Offset:end]

	out := make([]*snapshot.Record, 0, len(pageRecords))
	for i := range pageRecords {
		record := pageRecords[i]
		out = append(out, &record)
	}

	var nextOffset uint32
	if end < total {
		nextOffset = end
	}
	return out, nextOffset, nil
}

// DeleteSnapshot removes a snapshot record.
func (r *SnapshotRepository) DeleteSnapshot(_ context.Context, tenantID, id string) error {
	txn := r.database.DB.Txn(true)
	defer txn.Abort()
	raw, err := txn.First(constants.SnapshotsTable, "id", tenantID, id)
	if err != nil {
		return err
	}
	if raw == nil {
		return snapshot.ErrSnapshotNotFound
	}
	if err = txn.Delete(constants.SnapshotsTable, raw); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

// AppendAuditEvent stores an audit event.
func (r *SnapshotRepository) AppendAuditEvent(_ context.Context, event *snapshot.AuditRecord) error {
	txn := r.database.DB.Txn(true)
	defer txn.Abort()
	if err := txn.Insert(constants.AuditEventsTable, *event); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

// ListAuditEvents lists tenant audit events newest first with filters and
// offset pagination.
func (r *SnapshotRepository) ListAuditEvents(_ context.Context, tenantID string, filter snapshot.AuditFilter, page snapshot.Page) ([]*snapshot.AuditRecord, uint32, error) {
	txn := r.database.DB.Txn(false)
	defer txn.Abort()

	result, err := txn.Get(constants.AuditEventsTable, "tenant", tenantID)
	if err != nil {
		return nil, 0, err
	}

	events := make([]snapshot.AuditRecord, 0)
	for obj := result.Next(); obj != nil; obj = result.Next() {
		event, ok := obj.(snapshot.AuditRecord)
		if !ok {
			return nil, 0, errSnapshotTypeConversion
		}
		if filter.EventType != "" && event.EventType != filter.EventType {
			continue
		}
		if filter.SnapshotID != "" && event.SnapshotID != filter.SnapshotID {
			continue
		}
		events = append(events, event)
	}

	sort.Slice(events, func(i, j int) bool {
		if events[i].CreatedAt.Equal(events[j].CreatedAt) {
			return events[i].ID > events[j].ID
		}
		return events[i].CreatedAt.After(events[j].CreatedAt)
	})

	page = page.Normalize()
	total := uint32(len(events))
	if page.Offset >= total {
		return []*snapshot.AuditRecord{}, 0, nil
	}
	end := page.Offset + page.Size
	if end > total {
		end = total
	}
	pageEvents := events[page.Offset:end]

	out := make([]*snapshot.AuditRecord, 0, len(pageEvents))
	for i := range pageEvents {
		event := pageEvents[i]
		out = append(out, &event)
	}

	var nextOffset uint32
	if end < total {
		nextOffset = end
	}
	return out, nextOffset, nil
}

// Compile-time assertion that the repository implements snapshot.Repository.
var _ snapshot.Repository = (*SnapshotRepository)(nil)
