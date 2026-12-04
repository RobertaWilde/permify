package servers

import (
	"context"
	"log/slog"

	otelCodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/grpc/status"

	"github.com/Permify/permify/internal"
	"github.com/Permify/permify/internal/snapshot"
	v1 "github.com/Permify/permify/pkg/pb/base/v1"
)

// SnapshotServer exposes the snapshot/rollback domain service as a gRPC
// service (and, via grpc-gateway, as the REST API under /v1/tenants/...).
type SnapshotServer struct {
	v1.UnimplementedSnapshotServiceServer

	service *snapshot.Service
}

// NewSnapshotServer creates a new SnapshotServer.
func NewSnapshotServer(service *snapshot.Service) *SnapshotServer {
	return &SnapshotServer{service: service}
}

// CreateSnapshot creates a point-in-time snapshot of tenant relationship data.
func (s *SnapshotServer) CreateSnapshot(ctx context.Context, request *v1.CreateSnapshotRequest) (*v1.CreateSnapshotResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.create")
	defer span.End()

	response, err := s.service.Create(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

// ListSnapshots lists snapshots for a tenant.
func (s *SnapshotServer) ListSnapshots(ctx context.Context, request *v1.ListSnapshotsRequest) (*v1.ListSnapshotsResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.list")
	defer span.End()

	response, err := s.service.List(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

// GetSnapshot returns a single snapshot metadata.
func (s *SnapshotServer) GetSnapshot(ctx context.Context, request *v1.GetSnapshotRequest) (*v1.GetSnapshotResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.get")
	defer span.End()

	response, err := s.service.Get(ctx, request.GetTenantId(), request.GetSnapshotId())
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

// ValidateRollback runs the compatibility check for a rollback target.
func (s *SnapshotServer) ValidateRollback(ctx context.Context, request *v1.ValidateRollbackRequest) (*v1.ValidateRollbackResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.validate_rollback")
	defer span.End()

	response, err := s.service.Validate(ctx, request.GetTenantId(), request.GetSnapshotId())
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

// RollbackSnapshot restores the tenant data to a snapshot point in time.
func (s *SnapshotServer) RollbackSnapshot(ctx context.Context, request *v1.RollbackSnapshotRequest) (*v1.RollbackSnapshotResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.rollback")
	defer span.End()

	response, err := s.service.Rollback(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

// ListAuditEvents returns the snapshot/rollback audit trail.
func (s *SnapshotServer) ListAuditEvents(ctx context.Context, request *v1.ListAuditEventsRequest) (*v1.ListAuditEventsResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.list_audit_events")
	defer span.End()

	response, err := s.service.ListAudit(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

// DeleteSnapshot deletes a snapshot.
func (s *SnapshotServer) DeleteSnapshot(ctx context.Context, request *v1.DeleteSnapshotRequest) (*v1.DeleteSnapshotResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "snapshot.delete")
	defer span.End()

	response, err := s.service.Delete(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}
	return response, nil
}

var _ v1.SnapshotServiceServer = (*SnapshotServer)(nil)
