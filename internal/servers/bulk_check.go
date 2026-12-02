package servers

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Permify/permify/internal/invoke"
	v1 "github.com/Permify/permify/pkg/pb/base/v1"
)

// BulkCheckConfig controls how a PermissionServer executes BulkCheck batches.
// Zero values are replaced by DefaultBulkCheckConfig when the server is built.
// Per-request shard_size/concurrency/page_size override the defaults for a
// single call.
type BulkCheckConfig struct {
	// DefaultShardSize is the number of items grouped into one scheduling shard.
	DefaultShardSize int
	// DefaultConcurrency is the maximum number of concurrent check calls.
	DefaultConcurrency int
	// DefaultPageSize caps the items processed per call when the request does
	// not set page_size. 0 means no count cap (the call still respects its
	// context deadline and returns a cursor when the time budget is exhausted).
	DefaultPageSize int
	// MaxItems is the hard upper bound on the number of items accepted in one
	// request by the handler. The gRPC/HTTP validation layer enforces the
	// matching protobuf constraint.
	MaxItems int
}

const (
	defaultBulkShardSize   = 256
	defaultBulkConcurrency = 16
	defaultBulkPageSize    = 0
	defaultBulkMaxItems    = 100000

	maxBulkShardSize   = 10000
	maxBulkConcurrency = 256
	maxBulkPageSize    = 100000

	bulkCursorPrefix  = "pbc1."
	bulkCursorVersion = 1

	// bulkBudgetGrace is the fraction of the remaining client deadline kept as
	// a safety margin so a partial response can be serialized and sent before
	// the caller times out.
	bulkBudgetGraceRatio = 0.1
	bulkBudgetGraceMin   = 200 * time.Millisecond
	bulkBudgetGraceMax   = 2 * time.Second
)

// DefaultBulkCheckConfig returns the production defaults used when no explicit
// configuration is provided.
func DefaultBulkCheckConfig() BulkCheckConfig {
	return BulkCheckConfig{
		DefaultShardSize:   defaultBulkShardSize,
		DefaultConcurrency: defaultBulkConcurrency,
		DefaultPageSize:    defaultBulkPageSize,
		MaxItems:           defaultBulkMaxItems,
	}
}

// normalized returns a copy with every value clamped into its valid range and
// zero values replaced by the defaults.
func (c BulkCheckConfig) normalized() BulkCheckConfig {
	if c.DefaultShardSize <= 0 {
		c.DefaultShardSize = defaultBulkShardSize
	}
	if c.DefaultShardSize > maxBulkShardSize {
		c.DefaultShardSize = maxBulkShardSize
	}
	if c.DefaultConcurrency <= 0 {
		c.DefaultConcurrency = defaultBulkConcurrency
	}
	if c.DefaultConcurrency > maxBulkConcurrency {
		c.DefaultConcurrency = maxBulkConcurrency
	}
	if c.DefaultPageSize < 0 {
		c.DefaultPageSize = defaultBulkPageSize
	}
	if c.DefaultPageSize > maxBulkPageSize {
		c.DefaultPageSize = maxBulkPageSize
	}
	if c.MaxItems <= 0 {
		c.MaxItems = defaultBulkMaxItems
	}
	if c.MaxItems > maxBulkPageSize {
		c.MaxItems = maxBulkPageSize
	}
	return c
}

// PermissionServerOption customizes a PermissionServer.
type PermissionServerOption func(*PermissionServer)

// WithBulkCheckConfig sets the bulk execution configuration.
func WithBulkCheckConfig(cfg BulkCheckConfig) PermissionServerOption {
	return func(s *PermissionServer) {
		s.bulkCfg = cfg.normalized()
	}
}

// bulkCursorPayload is the opaque, stateless continuation token. It encodes
// the resume offset inside the submitted batch together with a fingerprint of
// the batch identity so a cursor cannot be replayed against a different
// request.
type bulkCursorPayload struct {
	Version     int    `json:"v"`
	TenantID    string `json:"t"`
	Total       int    `json:"n"`
	Offset      int    `json:"o"`
	Fingerprint string `json:"fp"`
}

func encodeBulkCursor(p *bulkCursorPayload) string {
	raw, err := json.Marshal(p)
	if err != nil {
		// All fields are strings/ints; marshalling cannot fail.
		panic(fmt.Sprintf("encode bulk cursor: %v", err))
	}
	return bulkCursorPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func decodeBulkCursor(token string) (*bulkCursorPayload, error) {
	if token == "" {
		return nil, errors.New("empty cursor")
	}
	encoded, ok := strings.CutPrefix(token, bulkCursorPrefix)
	if !ok {
		return nil, errors.New("unrecognized cursor format")
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("cursor is not valid base64: %w", err)
	}
	p := &bulkCursorPayload{}
	if err := json.Unmarshal(raw, p); err != nil {
		return nil, fmt.Errorf("cursor payload is not valid JSON: %w", err)
	}
	if p.Version != bulkCursorVersion {
		return nil, fmt.Errorf("unsupported cursor version %d", p.Version)
	}
	return p, nil
}

// validateCursor checks that the cursor belongs to the request it is presented
// with and that its offset is inside the batch.
func (p *bulkCursorPayload) validateCursor(req *v1.PermissionBulkCheckRequest, fingerprint string) error {
	if p.TenantID != req.GetTenantId() {
		return errors.New("cursor tenant does not match the request tenant")
	}
	if p.Total != len(req.GetItems()) {
		return fmt.Errorf("cursor batch size %d does not match %d submitted items", p.Total, len(req.GetItems()))
	}
	if p.Fingerprint != fingerprint {
		return errors.New("cursor does not match the submitted batch contents")
	}
	if p.Offset < 0 || p.Offset > p.Total {
		return fmt.Errorf("cursor offset %d is out of range [0,%d]", p.Offset, p.Total)
	}
	return nil
}

// bulkBatchFingerprint hashes the client-controlled fields that define a batch
// of checks: tenant, the items themselves and the shared context/arguments.
// Request metadata is intentionally excluded: the invoker fills
// schema_version/snap_token on the shared metadata pointer while checks run,
// which would otherwise make a reused in-process request change fingerprint
// between pages. The cursor and pagination controls are excluded as well.
func bulkBatchFingerprint(req *v1.PermissionBulkCheckRequest) string {
	identity := &v1.PermissionBulkCheckRequest{
		TenantId:  req.GetTenantId(),
		Items:     req.GetItems(),
		Context:   req.GetContext(),
		Arguments: req.GetArguments(),
	}
	raw, err := proto.Marshal(identity)
	if err != nil {
		// Fallback that still distinguishes batches in the extremely unlikely
		// case proto marshaling fails.
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d", req.GetTenantId(), len(req.GetItems()))))
		return hex.EncodeToString(sum[:16])
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}

// resolveBulkCallOptions merges request-level overrides with server defaults
// and clamps the resulting values.
func (r *PermissionServer) resolveBulkCallOptions(req *v1.PermissionBulkCheckRequest) (shardSize, concurrency, pageSize int) {
	shardSize = r.bulkCfg.DefaultShardSize
	if v := int(req.GetShardSize()); v > 0 {
		shardSize = v
	}
	if shardSize > maxBulkShardSize {
		shardSize = maxBulkShardSize
	}

	concurrency = r.bulkCfg.DefaultConcurrency
	if v := int(req.GetConcurrency()); v > 0 {
		concurrency = v
	}
	if concurrency > maxBulkConcurrency {
		concurrency = maxBulkConcurrency
	}
	if concurrency < 1 {
		concurrency = 1
	}

	pageSize = r.bulkCfg.DefaultPageSize
	if v := int(req.GetPageSize()); v > 0 {
		pageSize = v
	}
	if pageSize > maxBulkPageSize {
		pageSize = maxBulkPageSize
	}
	return shardSize, concurrency, pageSize
}

// bulkWorkContext returns a context that is cancelled at a safe point before
// the caller's deadline so the handler can return partial results and a
// cursor instead of being killed mid-response. When the parent context has no
// deadline the returned context is the parent itself (no time slicing).
func bulkWorkContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ctx, func() {}
	}
	remaining := time.Until(deadline)
	grace := time.Duration(float64(remaining) * bulkBudgetGraceRatio)
	if grace < bulkBudgetGraceMin {
		grace = bulkBudgetGraceMin
	}
	if grace > bulkBudgetGraceMax {
		grace = bulkBudgetGraceMax
	}
	safeDeadline := time.Now().Add(remaining - grace)
	if !safeDeadline.After(time.Now()) {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, safeDeadline)
}

// bulkJob is one scheduled item. The WaitGroup tracks completion of the shard
// the job belongs to, allowing the feeder to barrier at shard boundaries.
type bulkJob struct {
	index int
	done  *sync.WaitGroup
}

// executeBulkWindow processes items with global indices [start, end) by
// splitting them into shards of shardSize and running a fixed pool of
// concurrency workers. It returns a slice aligned to the window; an entry is
// nil when the item was not checked definitively (for example because the
// time budget expired and the check was aborted), in which case it must be
// retried on continuation.
func executeBulkWindow(
	ctx context.Context,
	checker invoke.Check,
	req *v1.PermissionBulkCheckRequest,
	start, end, shardSize, concurrency int,
) []*v1.PermissionCheckResponse {
	results := make([]*v1.PermissionCheckResponse, end-start)
	if start >= end {
		return results
	}

	jobs := make(chan bulkJob)
	var poolWG sync.WaitGroup
	for worker := 0; worker < concurrency; worker++ {
		poolWG.Add(1)
		go func() {
			defer poolWG.Done()
			for job := range jobs {
				processBulkJob(ctx, checker, req, start, results, job)
			}
		}()
	}

	// Feed shards one at a time. Each shard is fully processed (all enqueued
	// jobs completed) before the next shard is scheduled, which bounds
	// in-flight work and gives a clean shard-level checkpoint.
	for shardStart := start; shardStart < end; shardStart += shardSize {
		if ctx.Err() != nil {
			break
		}
		shardEnd := shardStart + shardSize
		if shardEnd > end {
			shardEnd = end
		}

		var shardWG sync.WaitGroup
		for index := shardStart; index < shardEnd; index++ {
			shardWG.Add(1)
			select {
			case jobs <- bulkJob{index: index, done: &shardWG}:
			case <-ctx.Done():
				// The job was not enqueued; balance the WaitGroup and stop
				// feeding this and later shards.
				shardWG.Done()
				break
			}
		}
		shardWG.Wait()
		if ctx.Err() != nil {
			break
		}
	}

	close(jobs)
	poolWG.Wait()
	return results
}

// processBulkJob runs one item check and stores the result at the
// window-aligned position. Each enqueued job signals its shard WaitGroup
// exactly once. A panic is converted into a DENIED result so a single
// pathological item cannot take down the whole batch.
func processBulkJob(
	ctx context.Context,
	checker invoke.Check,
	req *v1.PermissionBulkCheckRequest,
	windowStart int,
	results []*v1.PermissionCheckResponse,
	job bulkJob,
) {
	defer job.done.Done()
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.ErrorContext(ctx, "panic recovered in bulk check", "index", job.index, "panic", recovered)
			results[job.index-windowStart] = deniedBulkResponse(0)
		}
	}()

	item := req.GetItems()[job.index]
	results[job.index-windowStart] = checkBulkItem(ctx, checker, req, item)
}

// checkBulkItem validates and executes a single bulk item. It returns nil when
// the check was aborted by context cancellation/deadline so the caller can
// retry the item on the next page; every other outcome is a definitive
// PermissionCheckResponse (validation and check failures become DENIED,
// matching the historical BulkCheck behavior).
func checkBulkItem(
	ctx context.Context,
	checker invoke.Check,
	req *v1.PermissionBulkCheckRequest,
	item *v1.PermissionBulkCheckRequestItem,
) *v1.PermissionCheckResponse {
	if validationErr := protovalidate.Validate(item); validationErr != nil {
		return deniedBulkResponse(0)
	}

	// Each concurrent check gets its own metadata copy: DirectInvoker.Check
	// fills schema_version/snap_token on the metadata it receives, and sharing
	// the bulk request's metadata across workers would race on those writes.
	var checkMetadata *v1.PermissionCheckRequestMetadata
	if req.GetMetadata() != nil {
		checkMetadata = proto.Clone(req.GetMetadata()).(*v1.PermissionCheckRequestMetadata)
	}

	checkRequest := &v1.PermissionCheckRequest{
		TenantId:   req.GetTenantId(),
		Subject:    item.GetSubject(),
		Entity:     item.GetEntity(),
		Permission: item.GetPermission(),
		Metadata:   checkMetadata,
		Context:    req.GetContext(),
		Arguments:  req.GetArguments(),
	}

	response, err := checker.Check(ctx, checkRequest)
	if err != nil {
		if isBulkContextError(err) {
			return nil
		}
		slog.ErrorContext(ctx, "check failed in bulk operation", "error", err.Error(), "permission", item.GetPermission())
		return deniedBulkResponse(1)
	}

	return &v1.PermissionCheckResponse{
		Can:      response.GetCan(),
		Metadata: response.GetMetadata(),
	}
}

func deniedBulkResponse(checkCount int32) *v1.PermissionCheckResponse {
	return &v1.PermissionCheckResponse{
		Can: v1.CheckResult_CHECK_RESULT_DENIED,
		Metadata: &v1.PermissionCheckResponseMetadata{
			CheckCount: checkCount,
		},
	}
}

// isBulkContextError reports whether err is a cancellation/deadline error that
// should make the item eligible for retry rather than being recorded as DENIED.
func isBulkContextError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	code := status.Code(err)
	return code == codes.Canceled || code == codes.DeadlineExceeded
}
