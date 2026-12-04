package snapshot

import (
	"context"
	"errors"
)

// Repository persists snapshot records and audit events. It is implemented by
// the in-memory and PostgreSQL storage backends.
type Repository interface {
	// PutSnapshot stores a snapshot record (including its payload).
	PutSnapshot(ctx context.Context, record *Record) error

	// GetSnapshot returns the snapshot with the given id for the tenant.
	// It returns ErrSnapshotNotFound when no such snapshot exists.
	GetSnapshot(ctx context.Context, tenantID, id string) (*Record, error)

	// ListSnapshots returns tenant snapshots ordered by creation time
	// (newest first), filtered by an optional name substring and paginated
	// with an offset based Page. The returned nextOffset is zero when there
	// are no more records.
	ListSnapshots(ctx context.Context, tenantID, nameContains string, page Page) (records []*Record, nextOffset uint32, err error)

	// DeleteSnapshot removes the snapshot record and its payload. It returns
	// ErrSnapshotNotFound when the snapshot does not exist.
	DeleteSnapshot(ctx context.Context, tenantID, id string) error

	// AppendAuditEvent stores an audit event.
	AppendAuditEvent(ctx context.Context, event *AuditRecord) error

	// ListAuditEvents returns tenant audit events ordered by creation time
	// (newest first), filtered and paginated. The returned nextOffset is zero
	// when there are no more records.
	ListAuditEvents(ctx context.Context, tenantID string, filter AuditFilter, page Page) (events []*AuditRecord, nextOffset uint32, err error)
}

// ErrSnapshotNotFound is returned when a requested snapshot does not exist.
var ErrSnapshotNotFound = &notFoundError{message: "snapshot not found"}

type notFoundError struct{ message string }

func (e *notFoundError) Error() string { return e.message }

// IsNotFound reports whether err is a snapshot not-found error.
func IsNotFound(err error) bool {
	return errors.Is(err, ErrSnapshotNotFound)
}
