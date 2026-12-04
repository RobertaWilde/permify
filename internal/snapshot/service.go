package snapshot

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Permify/permify/internal/storage"
	"github.com/Permify/permify/pkg/database"
	base "github.com/Permify/permify/pkg/pb/base/v1"
)

// Service orchestrates snapshot creation, compatibility validation,
// point-in-time rollback and the audit trail. It is transport agnostic: the
// gRPC/REST server layer translates between protobuf requests and these
// methods.
type Service struct {
	repo Repository
	dr   storage.DataReader
	dw   storage.DataWriter
	sr   storage.SchemaReader
	log  *slog.Logger
	now  func() time.Time
}

// NewService creates a snapshot Service.
func NewService(repo Repository, dr storage.DataReader, dw storage.DataWriter, sr storage.SchemaReader, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		repo: repo,
		dr:   dr,
		dw:   dw,
		sr:   sr,
		log:  logger,
		now:  time.Now,
	}
}

// Create captures the current tenant relationship data as a new snapshot.
func (s *Service) Create(ctx context.Context, req *base.CreateSnapshotRequest) (*base.CreateSnapshotResponse, error) {
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}

	data, snapToken, err := s.captureData(ctx, req.GetTenantId())
	if err != nil {
		s.log.ErrorContext(ctx, "snapshot: failed to capture data", slog.String("tenant_id", req.GetTenantId()), slog.Any("error", err))
		return nil, status.Error(codes.Internal, "failed to capture snapshot data: "+err.Error())
	}

	payload, checksum, err := EncodePayload(data)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to encode snapshot payload: "+err.Error())
	}

	schemaVersion := s.currentSchemaVersion(ctx, req.GetTenantId())

	record := &Record{
		ID:             NewID("snap_"),
		TenantID:       req.GetTenantId(),
		Name:           req.GetName(),
		Description:    req.GetDescription(),
		Kind:           KindManual,
		CreatedBy:      actorOrAnonymous(req.GetActor()),
		CreatedAt:      s.now().UTC(),
		SnapToken:      snapToken,
		SchemaVersion:  schemaVersion,
		TupleCount:     uint64(len(data.GetTuples())),
		AttributeCount: uint64(len(data.GetAttributes())),
		Checksum:       checksum,
		Payload:        payload,
	}

	if err = s.repo.PutSnapshot(ctx, record); err != nil {
		s.log.ErrorContext(ctx, "snapshot: failed to persist snapshot", slog.String("snapshot_id", record.ID), slog.Any("error", err))
		return nil, status.Error(codes.Internal, "failed to store snapshot: "+err.Error())
	}

	detail, _ := json.Marshal(map[string]any{
		"name":            record.Name,
		"tuple_count":     record.TupleCount,
		"attribute_count": record.AttributeCount,
		"checksum":        record.Checksum,
		"snap_token":      record.SnapToken,
		"schema_version":  record.SchemaVersion,
	})
	s.appendAudit(ctx, &AuditRecord{
		ID:           NewID("aud_"),
		TenantID:     record.TenantID,
		EventType:    EventCreated,
		Action:       "create_snapshot",
		Actor:        record.CreatedBy,
		CreatedAt:    record.CreatedAt,
		SnapshotID:   record.ID,
		SnapshotName: record.Name,
		Status:       StatusSuccess,
		Detail:       string(detail),
		RequestID:    req.GetRequestId(),
	})

	s.log.InfoContext(ctx, "snapshot created",
		slog.String("tenant_id", record.TenantID),
		slog.String("snapshot_id", record.ID),
		slog.Uint64("tuples", record.TupleCount),
		slog.Uint64("attributes", record.AttributeCount),
	)

	return &base.CreateSnapshotResponse{Snapshot: ToSnapshotPB(record)}, nil
}

// List returns snapshots for a tenant, newest first.
func (s *Service) List(ctx context.Context, req *base.ListSnapshotsRequest) (*base.ListSnapshotsResponse, error) {
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}

	page := Page{Size: req.GetPageSize(), Offset: decodeOffsetToken(req.GetContinuousToken())}.Normalize()
	records, nextOffset, err := s.repo.ListSnapshots(ctx, req.GetTenantId(), req.GetNameContains(), page)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to list snapshots: "+err.Error())
	}

	snapshots := make([]*base.Snapshot, 0, len(records))
	for _, record := range records {
		snapshots = append(snapshots, ToSnapshotPB(record))
	}

	return &base.ListSnapshotsResponse{
		Snapshots:       snapshots,
		ContinuousToken: encodeOffsetToken(nextOffset),
	}, nil
}

// Get returns a single snapshot metadata.
func (s *Service) Get(ctx context.Context, tenantID, snapshotID string) (*base.GetSnapshotResponse, error) {
	record, err := s.loadSnapshot(ctx, tenantID, snapshotID)
	if err != nil {
		return nil, err
	}
	return &base.GetSnapshotResponse{Snapshot: ToSnapshotPB(record)}, nil
}

// Validate runs the pre-rollback compatibility check without mutating data.
func (s *Service) Validate(ctx context.Context, tenantID, snapshotID string) (*base.ValidateRollbackResponse, error) {
	record, report, err := s.buildReport(ctx, tenantID, snapshotID)
	if err != nil {
		return nil, err
	}

	detail, _ := json.Marshal(map[string]any{
		"compatible":      report.GetCompatible(),
		"issue_count":     len(report.GetIssues()),
		"current_schema":  report.GetCurrentSchemaVersion(),
		"snapshot_schema": report.GetSnapshotSchemaVersion(),
		"tuple_count":     record.TupleCount,
		"attribute_count": record.AttributeCount,
	})
	s.appendAudit(ctx, &AuditRecord{
		ID:           NewID("aud_"),
		TenantID:     tenantID,
		EventType:    EventValidationChecked,
		Action:       "validate_rollback",
		Actor:        "api",
		CreatedAt:    s.now().UTC(),
		SnapshotID:   record.ID,
		SnapshotName: record.Name,
		Status:       StatusSuccess,
		Detail:       string(detail),
	})

	return &base.ValidateRollbackResponse{Report: report}, nil
}

// Rollback restores the tenant data to the snapshot state after running the
// compatibility validation.
func (s *Service) Rollback(ctx context.Context, req *base.RollbackSnapshotRequest) (*base.RollbackSnapshotResponse, error) {
	tenantID := req.GetTenantId()
	snapshotID := req.GetSnapshotId()
	actor := actorOrAnonymous(req.GetActor())

	record, report, err := s.buildReport(ctx, tenantID, snapshotID)
	if err != nil {
		return nil, err
	}

	if !report.GetCompatible() {
		detail, _ := json.Marshal(map[string]any{
			"reason":          "compatibility_check_failed",
			"issue_count":     len(report.GetIssues()),
			"first_issue":     report.GetIssues()[0].GetMessage(),
			"current_schema":  report.GetCurrentSchemaVersion(),
			"snapshot_schema": report.GetSnapshotSchemaVersion(),
			"reason_note":     req.GetReason(),
		})
		s.appendAudit(ctx, &AuditRecord{
			ID:           NewID("aud_"),
			TenantID:     tenantID,
			EventType:    EventRollbackRejected,
			Action:       "rollback_snapshot",
			Actor:        actor,
			CreatedAt:    s.now().UTC(),
			SnapshotID:   record.ID,
			SnapshotName: record.Name,
			Status:       StatusRejected,
			Detail:       string(detail),
			RequestID:    req.GetRequestId(),
		})
		s.log.WarnContext(ctx, "snapshot rollback rejected by compatibility check",
			slog.String("tenant_id", tenantID),
			slog.String("snapshot_id", snapshotID),
			slog.Int("issues", len(report.GetIssues())),
		)
		return nil, status.Errorf(codes.FailedPrecondition,
			"rollback to snapshot %s refused: snapshot data is incompatible with the current schema (%d issue(s); first: %s)",
			snapshotID, len(report.GetIssues()), report.GetIssues()[0].GetMessage())
	}

	if req.GetDryRun() {
		detail, _ := json.Marshal(map[string]any{
			"dry_run":         true,
			"tuple_count":     record.TupleCount,
			"attribute_count": record.AttributeCount,
			"compatible":      true,
			"reason_note":     req.GetReason(),
		})
		event := s.appendAudit(ctx, &AuditRecord{
			ID:           NewID("aud_"),
			TenantID:     tenantID,
			EventType:    EventRollbackDryRun,
			Action:       "rollback_snapshot_dry_run",
			Actor:        actor,
			CreatedAt:    s.now().UTC(),
			SnapshotID:   record.ID,
			SnapshotName: record.Name,
			Status:       StatusDryRun,
			Detail:       string(detail),
			RequestID:    req.GetRequestId(),
		})
		return &base.RollbackSnapshotResponse{
			AuditEventId:       event.ID,
			SnapshotId:         record.ID,
			RestoredTuples:     record.TupleCount,
			RestoredAttributes: record.AttributeCount,
			Report:             report,
		}, nil
	}

	// Optional automatic safety snapshot of the current (about to be replaced)
	// state so the rollback is itself reversible. Defaults to enabled.
	var safetyID string
	createSafety := true
	if req.CreateSafetySnapshot != nil {
		createSafety = req.GetCreateSafetySnapshot()
	}
	if createSafety {
		safetyRecord, err := s.createSafetySnapshot(ctx, tenantID, record)
		if err != nil {
			return nil, status.Error(codes.Internal, "failed to create pre-rollback safety snapshot: "+err.Error())
		}
		safetyID = safetyRecord.ID
	}

	data, err := DecodePayload(record.Payload)
	if err != nil {
		return nil, status.Error(codes.Internal, "snapshot payload is unreadable: "+err.Error())
	}
	if ChecksumPayload(record.Payload) != record.Checksum {
		return nil, status.Error(codes.Internal, "snapshot payload checksum mismatch; refusing to roll back")
	}

	newToken, err := s.dw.ReplaceAll(
		ctx,
		tenantID,
		database.NewTupleCollection(data.GetTuples()...),
		database.NewAttributeCollection(data.GetAttributes()...),
	)
	if err != nil {
		s.log.ErrorContext(ctx, "snapshot: rollback restore failed", slog.String("snapshot_id", snapshotID), slog.Any("error", err))
		return nil, status.Error(codes.Internal, "rollback restore failed: "+err.Error())
	}

	rolledAt := s.now().UTC()
	detail, _ := json.Marshal(map[string]any{
		"actor":               actor,
		"reason":              req.GetReason(),
		"request_id":          req.GetRequestId(),
		"snapshot_id":         record.ID,
		"snapshot_name":       record.Name,
		"restored_tuples":     record.TupleCount,
		"restored_attributes": record.AttributeCount,
		"new_snap_token":      newToken.String(),
		"safety_snapshot_id":  safetyID,
		"schema_version":      record.SchemaVersion,
		"compatibility_ok":    report.GetCompatible(),
		"issue_count":         len(report.GetIssues()),
	})
	event := s.appendAudit(ctx, &AuditRecord{
		ID:               NewID("aud_"),
		TenantID:         tenantID,
		EventType:        EventRollback,
		Action:           "rollback_snapshot",
		Actor:            actor,
		CreatedAt:        rolledAt,
		SnapshotID:       record.ID,
		SnapshotName:     record.Name,
		Status:           StatusSuccess,
		Detail:           string(detail),
		RequestID:        req.GetRequestId(),
		SafetySnapshotID: safetyID,
	})

	s.log.InfoContext(ctx, "snapshot rollback completed",
		slog.String("tenant_id", tenantID),
		slog.String("snapshot_id", snapshotID),
		slog.String("audit_event_id", event.ID),
		slog.String("safety_snapshot_id", safetyID),
		slog.Uint64("restored_tuples", record.TupleCount),
		slog.Uint64("restored_attributes", record.AttributeCount),
	)

	return &base.RollbackSnapshotResponse{
		AuditEventId:       event.ID,
		SnapshotId:         record.ID,
		NewSnapToken:       newToken.String(),
		RestoredTuples:     record.TupleCount,
		RestoredAttributes: record.AttributeCount,
		SafetySnapshotId:   safetyID,
		Report:             report,
		RolledBackAt:       timestamppb.New(rolledAt),
	}, nil
}

// ListAudit returns the audit trail for a tenant.
func (s *Service) ListAudit(ctx context.Context, req *base.ListAuditEventsRequest) (*base.ListAuditEventsResponse, error) {
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}
	page := Page{Size: req.GetPageSize(), Offset: decodeOffsetToken(req.GetContinuousToken())}.Normalize()
	events, nextOffset, err := s.repo.ListAuditEvents(ctx, req.GetTenantId(), AuditFilter{
		EventType:  req.GetEventType(),
		SnapshotID: req.GetSnapshotId(),
	}, page)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to list audit events: "+err.Error())
	}
	pbEvents := make([]*base.AuditEvent, 0, len(events))
	for _, event := range events {
		pbEvents = append(pbEvents, ToAuditPB(event))
	}
	return &base.ListAuditEventsResponse{
		AuditEvents:     pbEvents,
		ContinuousToken: encodeOffsetToken(nextOffset),
	}, nil
}

// Delete removes a snapshot and records an audit event.
func (s *Service) Delete(ctx context.Context, req *base.DeleteSnapshotRequest) (*base.DeleteSnapshotResponse, error) {
	if req.GetTenantId() == "" || req.GetSnapshotId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id and snapshot_id are required")
	}
	record, err := s.loadSnapshot(ctx, req.GetTenantId(), req.GetSnapshotId())
	if err != nil {
		return nil, err
	}
	if err = s.repo.DeleteSnapshot(ctx, req.GetTenantId(), req.GetSnapshotId()); err != nil {
		return nil, status.Error(codes.Internal, "failed to delete snapshot: "+err.Error())
	}
	event := s.appendAudit(ctx, &AuditRecord{
		ID:           NewID("aud_"),
		TenantID:     req.GetTenantId(),
		EventType:    EventDeleted,
		Action:       "delete_snapshot",
		Actor:        actorOrAnonymous(req.GetActor()),
		CreatedAt:    s.now().UTC(),
		SnapshotID:   record.ID,
		SnapshotName: record.Name,
		Status:       StatusSuccess,
		Detail:       fmt.Sprintf(`{"kind":%q}`, record.Kind),
	})
	return &base.DeleteSnapshotResponse{Deleted: true, AuditEventId: event.ID}, nil
}

// captureData dumps all relation tuples and attributes of the tenant at the
// current head snapshot.
func (s *Service) captureData(ctx context.Context, tenantID string) (*base.SnapshotData, string, error) {
	head, err := s.dr.HeadSnapshot(ctx, tenantID)
	if err != nil {
		return nil, "", err
	}
	snapToken := head.Encode().String()

	tupleIter, err := s.dr.QueryRelationships(ctx, tenantID, &base.TupleFilter{}, snapToken, database.NewCursorPagination())
	if err != nil {
		return nil, "", err
	}
	tuples := make([]*base.Tuple, 0)
	for tupleIter.HasNext() {
		tuples = append(tuples, tupleIter.GetNext())
	}

	attrIter, err := s.dr.QueryAttributes(ctx, tenantID, &base.AttributeFilter{}, snapToken, database.NewCursorPagination())
	if err != nil {
		return nil, "", err
	}
	attributes := make([]*base.Attribute, 0)
	for attrIter.HasNext() {
		attributes = append(attributes, attrIter.GetNext())
	}

	return &base.SnapshotData{Tuples: tuples, Attributes: attributes}, snapToken, nil
}

// createSafetySnapshot captures the current state and stores it as a
// pre_rollback safety snapshot linked to the rollback target.
func (s *Service) createSafetySnapshot(ctx context.Context, tenantID string, target *Record) (*Record, error) {
	data, snapToken, err := s.captureData(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	payload, checksum, err := EncodePayload(data)
	if err != nil {
		return nil, err
	}
	record := &Record{
		ID:             NewID("snap_"),
		TenantID:       tenantID,
		Name:           "pre-rollback safety snapshot of " + target.ID,
		Description:    "Automatic safety snapshot captured before rolling back to " + target.ID,
		Kind:           KindPreRollback,
		CreatedBy:      "snapshot-service",
		CreatedAt:      s.now().UTC(),
		SnapToken:      snapToken,
		SchemaVersion:  s.currentSchemaVersion(ctx, tenantID),
		TupleCount:     uint64(len(data.GetTuples())),
		AttributeCount: uint64(len(data.GetAttributes())),
		Checksum:       checksum,
		Payload:        payload,
	}
	if err = s.repo.PutSnapshot(ctx, record); err != nil {
		return nil, err
	}
	return record, nil
}

// buildReport loads the snapshot, decodes its payload and validates it against
// the current schema.
func (s *Service) buildReport(ctx context.Context, tenantID, snapshotID string) (*Record, *base.RollbackCompatibilityReport, error) {
	record, err := s.loadSnapshot(ctx, tenantID, snapshotID)
	if err != nil {
		return nil, nil, err
	}
	data, err := DecodePayload(record.Payload)
	if err != nil {
		return nil, nil, status.Error(codes.Internal, "snapshot payload is unreadable: "+err.Error())
	}
	if ChecksumPayload(record.Payload) != record.Checksum {
		return nil, nil, status.Error(codes.Internal, "snapshot payload checksum mismatch")
	}

	currentVersion := s.currentSchemaVersion(ctx, tenantID)
	schemaDef, err := s.sr.ReadSchema(ctx, tenantID, currentVersion)
	if err != nil {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "cannot load current schema for tenant %s: %v", tenantID, err)
	}
	report := ValidateAgainstSchema(schemaDef, currentVersion, record.SchemaVersion, data)
	return record, report, nil
}

func (s *Service) loadSnapshot(ctx context.Context, tenantID, snapshotID string) (*Record, error) {
	record, err := s.repo.GetSnapshot(ctx, tenantID, snapshotID)
	if err != nil {
		if IsNotFound(err) {
			return nil, status.Errorf(codes.NotFound, "snapshot %s not found for tenant %s", snapshotID, tenantID)
		}
		return nil, status.Error(codes.Internal, "failed to load snapshot: "+err.Error())
	}
	return record, nil
}

func (s *Service) currentSchemaVersion(ctx context.Context, tenantID string) string {
	version, err := s.sr.HeadVersion(ctx, tenantID)
	if err != nil {
		s.log.DebugContext(ctx, "snapshot: could not resolve head schema version", slog.String("tenant_id", tenantID), slog.Any("error", err))
		return ""
	}
	return version
}

// appendAudit persists an audit event. A failure is logged but does not break
// the primary operation; callers that need the event id for the response get
// the constructed event back regardless.
func (s *Service) appendAudit(ctx context.Context, event *AuditRecord) *AuditRecord {
	if event.CreatedAt.IsZero() {
		event.CreatedAt = s.now().UTC()
	}
	if event.ID == "" {
		event.ID = NewID("aud_")
	}
	if err := s.repo.AppendAuditEvent(ctx, event); err != nil {
		s.log.ErrorContext(ctx, "snapshot: failed to append audit event",
			slog.String("tenant_id", event.TenantID),
			slog.String("event_type", event.EventType),
			slog.Any("error", err))
	}
	return event
}

func actorOrAnonymous(actor string) string {
	if actor == "" {
		return "anonymous"
	}
	return actor
}

// ToSnapshotPB maps a persisted record to its protobuf representation.
func ToSnapshotPB(record *Record) *base.Snapshot {
	if record == nil {
		return nil
	}
	return &base.Snapshot{
		Id:             record.ID,
		TenantId:       record.TenantID,
		Name:           record.Name,
		Description:    record.Description,
		CreatedAt:      timestamppb.New(record.CreatedAt),
		CreatedBy:      record.CreatedBy,
		SnapToken:      record.SnapToken,
		SchemaVersion:  record.SchemaVersion,
		TupleCount:     record.TupleCount,
		AttributeCount: record.AttributeCount,
		Checksum:       record.Checksum,
		Kind:           record.Kind,
	}
}

// ToAuditPB maps a persisted audit record to its protobuf representation.
func ToAuditPB(event *AuditRecord) *base.AuditEvent {
	if event == nil {
		return nil
	}
	return &base.AuditEvent{
		Id:               event.ID,
		TenantId:         event.TenantID,
		EventType:        event.EventType,
		Action:           event.Action,
		Actor:            event.Actor,
		CreatedAt:        timestamppb.New(event.CreatedAt),
		SnapshotId:       event.SnapshotID,
		SnapshotName:     event.SnapshotName,
		Status:           event.Status,
		Detail:           event.Detail,
		RequestId:        event.RequestID,
		SafetySnapshotId: event.SafetySnapshotID,
	}
}

// encodeOffsetToken encodes an offset into an opaque continuous token. A zero
// offset encodes to an empty token (first page / no next page).
func encodeOffsetToken(offset uint32) string {
	if offset == 0 {
		return ""
	}
	raw := strconv.FormatUint(uint64(offset), 10)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// decodeOffsetToken decodes an offset token; malformed tokens reset to zero.
func decodeOffsetToken(token string) uint32 {
	if token == "" {
		return 0
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		if raw, err = base64.StdEncoding.DecodeString(token); err != nil {
			return 0
		}
	}
	offset, err := strconv.ParseUint(string(raw), 10, 32)
	if err != nil {
		return 0
	}
	return uint32(offset)
}
