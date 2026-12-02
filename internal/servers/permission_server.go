package servers

import (
	"context"
	"fmt"
	"log/slog"

	otelCodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Permify/permify/internal"
	"github.com/Permify/permify/internal/invoke"
	v1 "github.com/Permify/permify/pkg/pb/base/v1"
)

// PermissionServer - Structure for Permission Server
type PermissionServer struct {
	v1.UnimplementedPermissionServer

	invoker invoke.Invoker
	bulkCfg BulkCheckConfig
}

// NewPermissionServer - Creates new Permission Server
func NewPermissionServer(i invoke.Invoker, opts ...PermissionServerOption) *PermissionServer {
	server := &PermissionServer{
		invoker: i,
		bulkCfg: DefaultBulkCheckConfig(),
	}
	for _, opt := range opts {
		opt(server)
	}
	server.bulkCfg = server.bulkCfg.normalized()
	return server
}

// Check - Performs Authorization Check
func (r *PermissionServer) Check(ctx context.Context, request *v1.PermissionCheckRequest) (*v1.PermissionCheckResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "permissions.check")
	defer span.End()

	response, err := r.invoker.Check(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}

	return response, nil
}

// BulkCheck - Performs multiple authorization checks in a single request
func (r *PermissionServer) BulkCheck(ctx context.Context, request *v1.PermissionBulkCheckRequest) (*v1.PermissionBulkCheckResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "permissions.bulk-check")
	defer span.End()

	// Validate tenant_id
	if request.GetTenantId() == "" {
		err := status.Error(GetStatus(nil), "tenant_id is required")
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		return nil, err
	}

	checkItems := request.GetItems()

	// Validate number of requests
	if len(checkItems) == 0 {
		err := status.Error(GetStatus(nil), "at least one item is required")
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		return nil, err
	}

	if len(checkItems) > r.bulkCfg.MaxItems {
		err := status.Error(GetStatus(nil), fmt.Sprintf("maximum %d items allowed in a single bulk request", r.bulkCfg.MaxItems))
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		return nil, err
	}

	// A cursor resumes a previously partial batch. It is stateless: the client
	// resubmits the same items and the cursor identifies the next offset.
	fingerprint := bulkBatchFingerprint(request)
	offset := 0
	if cursorToken := request.GetCursor(); cursorToken != "" {
		cursor, err := decodeBulkCursor(cursorToken)
		if err != nil {
			err = status.Error(codes.InvalidArgument, "invalid bulk check cursor: "+err.Error())
			span.RecordError(err)
			span.SetStatus(otelCodes.Error, err.Error())
			return nil, err
		}
		if err := cursor.validateCursor(request, fingerprint); err != nil {
			err = status.Error(codes.InvalidArgument, "invalid bulk check cursor: "+err.Error())
			span.RecordError(err)
			span.SetStatus(otelCodes.Error, err.Error())
			return nil, err
		}
		offset = cursor.Offset
	}

	if offset > len(checkItems) {
		err := status.Error(codes.InvalidArgument, "bulk cursor offset is beyond the submitted items")
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		return nil, err
	}

	shardSize, concurrency, pageSize := r.resolveBulkCallOptions(request)

	// Stop slightly before the caller deadline so a partial page with a cursor
	// is returned instead of the call being killed by a timeout.
	workCtx, cancelBudget := bulkWorkContext(ctx)
	defer cancelBudget()

	windowEnd := len(checkItems)
	if pageSize > 0 && offset+pageSize < windowEnd {
		windowEnd = offset + pageSize
	}

	windowResults := executeBulkWindow(
		workCtx,
		r.invoker,
		request,
		offset,
		windowEnd,
		shardSize,
		concurrency,
	)

	// The page is the contiguous run of definitive results starting at offset.
	// Items left nil (their check was aborted by the budget) and any results
	// beyond the first gap are resumed from the gap on the next call.
	committed := 0
	for committed < len(windowResults) && windowResults[committed] != nil {
		committed++
	}
	pageResults := windowResults[:committed]
	nextOffset := offset + committed

	response := &v1.PermissionBulkCheckResponse{
		Results:        pageResults,
		StartIndex:     int32(offset),
		TotalCount:     int32(len(checkItems)),
		ProcessedCount: int32(nextOffset),
		Completed:      nextOffset >= len(checkItems),
	}

	if !response.Completed {
		response.NextCursor = encodeBulkCursor(&bulkCursorPayload{
			Version:     bulkCursorVersion,
			TenantID:    request.GetTenantId(),
			Total:       len(checkItems),
			Offset:      nextOffset,
			Fingerprint: fingerprint,
		})
	}

	return response, nil
}

// Expand - Get schema actions in a tree structure
func (r *PermissionServer) Expand(ctx context.Context, request *v1.PermissionExpandRequest) (*v1.PermissionExpandResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "permissions.expand")
	defer span.End()

	response, err := r.invoker.Expand(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}

	return response, nil
}

// LookupEntity -
func (r *PermissionServer) LookupEntity(ctx context.Context, request *v1.PermissionLookupEntityRequest) (*v1.PermissionLookupEntityResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "permissions.lookup-entity")
	defer span.End()

	response, err := r.invoker.LookupEntity(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}

	return response, nil
}

// LookupEntityStream -
func (r *PermissionServer) LookupEntityStream(request *v1.PermissionLookupEntityRequest, server v1.Permission_LookupEntityStreamServer) error {
	ctx, span := internal.Tracer.Start(server.Context(), "permissions.lookup-entity-stream")
	defer span.End()

	err := r.invoker.LookupEntityStream(ctx, request, server)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return status.Error(GetStatus(err), err.Error())
	}

	return nil
}

// LookupSubject -
func (r *PermissionServer) LookupSubject(ctx context.Context, request *v1.PermissionLookupSubjectRequest) (*v1.PermissionLookupSubjectResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "permissions.lookup-subject")
	defer span.End()

	response, err := r.invoker.LookupSubject(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}

	return response, nil
}

// SubjectPermission -
func (r *PermissionServer) SubjectPermission(ctx context.Context, request *v1.PermissionSubjectPermissionRequest) (*v1.PermissionSubjectPermissionResponse, error) {
	ctx, span := internal.Tracer.Start(ctx, "permissions.subject-permission")
	defer span.End()

	response, err := r.invoker.SubjectPermission(ctx, request)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelCodes.Error, err.Error())
		slog.ErrorContext(ctx, err.Error())
		return nil, status.Error(GetStatus(err), err.Error())
	}

	return response, nil
}
