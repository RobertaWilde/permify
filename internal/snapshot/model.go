// Package snapshot implements point-in-time snapshots and rollback of tenant
// relationship data (relation tuples and attributes), together with the
// pre-rollback compatibility validation and the rollback audit trail.
package snapshot

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// Snapshot kinds.
const (
	// KindManual marks a snapshot explicitly created by a caller.
	KindManual = "manual"
	// KindPreRollback marks the automatic safety snapshot captured right
	// before a rollback so the rollback itself can be undone.
	KindPreRollback = "pre_rollback"
)

// Audit event types recorded for the snapshot/rollback feature.
const (
	EventCreated           = "snapshot.created"
	EventRollback          = "snapshot.rollback"
	EventRollbackRejected  = "snapshot.rollback_rejected"
	EventRollbackDryRun    = "snapshot.rollback_dry_run"
	EventDeleted           = "snapshot.deleted"
	EventValidationChecked = "snapshot.validation_checked"
)

// Audit event statuses.
const (
	StatusSuccess  = "success"
	StatusRejected = "rejected"
	StatusDryRun   = "dry_run"
)

// Compatibility issue severities.
const (
	SeverityError   = "ERROR"
	SeverityWarning = "WARNING"
)

// Record is the persisted metadata of a snapshot together with its serialized
// SnapshotData payload (protobuf encoded base.v1.SnapshotData).
type Record struct {
	ID             string
	TenantID       string
	Name           string
	Description    string
	Kind           string
	CreatedBy      string
	CreatedAt      time.Time
	SnapToken      string
	SchemaVersion  string
	TupleCount     uint64
	AttributeCount uint64
	Checksum       string
	Payload        []byte
}

// AuditRecord is a single immutable audit entry for a snapshot operation.
type AuditRecord struct {
	ID               string
	TenantID         string
	EventType        string
	Action           string
	Actor            string
	CreatedAt        time.Time
	SnapshotID       string
	SnapshotName     string
	Status           string
	Detail           string
	RequestID        string
	SafetySnapshotID string
}

// AuditFilter narrows audit event listings.
type AuditFilter struct {
	EventType  string
	SnapshotID string
}

// Page is an opaque offset based pagination request. The zero value means the
// first page with DefaultPageSize.
type Page struct {
	Size   uint32
	Offset uint32
}

const (
	// DefaultPageSize is used when the caller does not provide a page size.
	DefaultPageSize uint32 = 50
	// MaxPageSize is the upper bound for page sizes.
	MaxPageSize uint32 = 100
)

// Normalize returns a page with a valid size and offset.
func (p Page) Normalize() Page {
	if p.Size == 0 {
		p.Size = DefaultPageSize
	}
	if p.Size > MaxPageSize {
		p.Size = MaxPageSize
	}
	return p
}

// NewID generates an opaque identifier with the given prefix.
func NewID(prefix string) string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand failure is not recoverable; fall back to a time based id.
		return prefix + time.Now().UTC().Format("20060102T150405.000000000")
	}
	return prefix + hex.EncodeToString(b)
}
