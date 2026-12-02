package servers

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v1 "github.com/Permify/permify/pkg/pb/base/v1"
)

// scriptedBulkInvoker is a Check-only invoker built on top of the shared fake.
// It returns a deterministic ALLOWED/DENIED decision derived from the entity
// id suffix (doc-<i>) and tracks peak in-flight checks and call count.
type scriptedBulkInvoker struct {
	fakePermissionInvoker

	mu        sync.Mutex
	active    int
	maxActive int
	calls     int64
	delay     time.Duration
}

func (s *scriptedBulkInvoker) Check(ctx context.Context, req *v1.PermissionCheckRequest) (*v1.PermissionCheckResponse, error) {
	s.mu.Lock()
	s.active++
	if s.active > s.maxActive {
		s.maxActive = s.active
	}
	atomic.AddInt64(&s.calls, 1)
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.active--
		s.mu.Unlock()
	}()

	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	index := -1
	if _, err := fmt.Sscanf(req.GetEntity().GetId(), "doc-%d", &index); err != nil {
		return &v1.PermissionCheckResponse{Can: v1.CheckResult_CHECK_RESULT_DENIED}, nil
	}
	can := v1.CheckResult_CHECK_RESULT_DENIED
	if index >= 0 && index%2 == 0 {
		can = v1.CheckResult_CHECK_RESULT_ALLOWED
	}
	return &v1.PermissionCheckResponse{
		Can:      can,
		Metadata: &v1.PermissionCheckResponseMetadata{CheckCount: 1},
	}, nil
}

func (s *scriptedBulkInvoker) peakConcurrency() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxActive
}

func newBulkItems(n int) []*v1.PermissionBulkCheckRequestItem {
	items := make([]*v1.PermissionBulkCheckRequestItem, n)
	for i := 0; i < n; i++ {
		items[i] = &v1.PermissionBulkCheckRequestItem{
			Entity:     &v1.Entity{Type: "doc", Id: fmt.Sprintf("doc-%d", i)},
			Permission: "read",
			Subject:    &v1.Subject{Type: "user", Id: "1"},
		}
	}
	return items
}

func newBulkRequest(n int) *v1.PermissionBulkCheckRequest {
	return &v1.PermissionBulkCheckRequest{
		TenantId:  "t1",
		Metadata:  &v1.PermissionCheckRequestMetadata{Depth: 20},
		Items:     newBulkItems(n),
		Context:   &v1.Context{},
		Arguments: []*v1.Argument{},
	}
}

// followBulkCursor runs the cursor loop until completion and returns the merged
// results indexed by the original request position.
func followBulkCursor(t *testing.T, srv *PermissionServer, req *v1.PermissionBulkCheckRequest) []*v1.PermissionCheckResponse {
	t.Helper()
	var merged []*v1.PermissionCheckResponse
	pages := 0
	for {
		resp, err := srv.BulkCheck(context.Background(), req)
		if err != nil {
			t.Fatalf("BulkCheck page %d failed: %v", pages+1, err)
		}
		pages++
		if merged == nil {
			merged = make([]*v1.PermissionCheckResponse, resp.GetTotalCount())
		}
		if got := resp.GetTotalCount(); int32(len(merged)) != got {
			t.Fatalf("total_count changed across pages: first=%d now=%d", len(merged), got)
		}
		start := int(resp.GetStartIndex())
		if start < 0 || start+len(resp.GetResults()) > len(merged) {
			t.Fatalf("page out of range: start=%d results=%d total=%d", start, len(resp.GetResults()), len(merged))
		}
		if resp.GetProcessedCount() != int32(start+len(resp.GetResults())) {
			t.Fatalf("processed_count=%d does not match start+len=%d", resp.GetProcessedCount(), start+len(resp.GetResults()))
		}
		for i, result := range resp.GetResults() {
			if merged[start+i] != nil {
				t.Fatalf("duplicate result at index %d", start+i)
			}
			merged[start+i] = result
		}
		if resp.GetCompleted() {
			if resp.GetNextCursor() != "" {
				t.Fatal("completed response must not carry a next_cursor")
			}
			return merged
		}
		if resp.GetNextCursor() == "" {
			t.Fatal("partial response must carry a next_cursor")
		}
		req.Cursor = resp.GetNextCursor()
		if pages > 100000 {
			t.Fatal("cursor loop did not terminate")
		}
	}
}

func assertMergedMatchesScripted(t *testing.T, merged []*v1.PermissionCheckResponse) {
	t.Helper()
	for i, result := range merged {
		if result == nil {
			t.Fatalf("index %d has no merged result", i)
		}
		want := v1.CheckResult_CHECK_RESULT_DENIED
		if i%2 == 0 {
			want = v1.CheckResult_CHECK_RESULT_ALLOWED
		}
		if result.GetCan() != want {
			t.Fatalf("index %d: can=%v want %v", i, result.GetCan(), want)
		}
	}
}

// TestBulkCheckSingleCallContract pins the original API contract for a request
// that completes in one call: results are aligned with items and the response
// is explicitly completed with no cursor.
func TestBulkCheckSingleCallContract(t *testing.T) {
	inv := &scriptedBulkInvoker{}
	srv := NewPermissionServer(inv)
	req := newBulkRequest(123)

	resp, err := srv.BulkCheck(context.Background(), req)
	if err != nil {
		t.Fatalf("BulkCheck failed: %v", err)
	}
	if !resp.GetCompleted() || resp.GetNextCursor() != "" {
		t.Fatalf("expected completed single-page response, got completed=%v cursor=%q", resp.GetCompleted(), resp.GetNextCursor())
	}
	if resp.GetStartIndex() != 0 || resp.GetTotalCount() != 123 || resp.GetProcessedCount() != 123 {
		t.Fatalf("unexpected counters: start=%d total=%d processed=%d", resp.GetStartIndex(), resp.GetTotalCount(), resp.GetProcessedCount())
	}
	if len(resp.GetResults()) != 123 {
		t.Fatalf("expected 123 results, got %d", len(resp.GetResults()))
	}
	assertMergedMatchesScripted(t, resp.GetResults())
	if inv.calls != 123 {
		t.Fatalf("expected 123 invoker calls, got %d", inv.calls)
	}
}

// TestBulkCheckCursorScales exercises the acceptance requirement at three
// batch scales: every page returns a cursor while incomplete, following the
// cursor merges into a complete, ordered result set identical to per-item
// decisions.
func TestBulkCheckCursorScales(t *testing.T) {
	scales := []int{100, 1_000, 10_000}
	for _, n := range scales {
		t.Run(fmt.Sprintf("scale-%d", n), func(t *testing.T) {
			inv := &scriptedBulkInvoker{}
			srv := NewPermissionServer(inv)
			req := newBulkRequest(n)
			req.ShardSize = 32
			req.Concurrency = 8
			req.PageSize = 377 // intentionally not a divisor of any scale

			merged := followBulkCursor(t, srv, req)
			if len(merged) != n {
				t.Fatalf("merged length=%d want %d", len(merged), n)
			}
			assertMergedMatchesScripted(t, merged)
			if inv.calls != int64(n) {
				t.Fatalf("invoker calls=%d want %d (no item may be checked twice)", inv.calls, n)
			}
			if peak := inv.peakConcurrency(); peak > 8 {
				t.Fatalf("peak concurrency=%d exceeds request limit 8", peak)
			}
		})
	}
}

// TestBulkCheckServerConcurrencyBound verifies the server-level default
// concurrency is enforced by the fixed worker pool.
func TestBulkCheckServerConcurrencyBound(t *testing.T) {
	inv := &scriptedBulkInvoker{}
	srv := NewPermissionServer(inv, WithBulkCheckConfig(BulkCheckConfig{
		DefaultShardSize:   64,
		DefaultConcurrency: 7,
	}))
	req := newBulkRequest(2_000)

	resp, err := srv.BulkCheck(context.Background(), req)
	if err != nil {
		t.Fatalf("BulkCheck failed: %v", err)
	}
	if !resp.GetCompleted() || len(resp.GetResults()) != 2_000 {
		t.Fatalf("expected full completion with 2000 results, got completed=%v n=%d", resp.GetCompleted(), len(resp.GetResults()))
	}
	if peak := inv.peakConcurrency(); peak > 7 {
		t.Fatalf("peak concurrency=%d exceeds server limit 7", peak)
	}
	assertMergedMatchesScripted(t, resp.GetResults())
}

// TestBulkCheckCursorRejectedForForeignBatch ensures cursors are bound to the
// tenant, size and contents of the batch they were issued for.
func TestBulkCheckCursorRejectedForForeignBatch(t *testing.T) {
	srv := NewPermissionServer(&scriptedBulkInvoker{})

	validReq := newBulkRequest(10)
	validReq.PageSize = 3
	first, err := srv.BulkCheck(context.Background(), validReq)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	if first.GetNextCursor() == "" {
		t.Fatal("expected a cursor for the paged request")
	}

	t.Run("garbage", func(t *testing.T) {
		req := newBulkRequest(10)
		req.Cursor = "not-a-cursor"
		_, err := srv.BulkCheck(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code=%v want InvalidArgument (err=%v)", status.Code(err), err)
		}
	})

	t.Run("tampered", func(t *testing.T) {
		req := newBulkRequest(10)
		token := first.GetNextCursor()
		req.Cursor = token[:len(token)-2] + "AA"
		_, err := srv.BulkCheck(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code=%v want InvalidArgument (err=%v)", status.Code(err), err)
		}
	})

	t.Run("wrong total", func(t *testing.T) {
		token := encodeBulkCursor(&bulkCursorPayload{Version: bulkCursorVersion, TenantID: "t1", Total: 999, Offset: 0, Fingerprint: "x"})
		req := newBulkRequest(10)
		req.Cursor = token
		_, err := srv.BulkCheck(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code=%v want InvalidArgument (err=%v)", status.Code(err), err)
		}
	})

	t.Run("wrong tenant", func(t *testing.T) {
		fp := bulkBatchFingerprint(newBulkRequest(10))
		token := encodeBulkCursor(&bulkCursorPayload{Version: bulkCursorVersion, TenantID: "other", Total: 10, Offset: 0, Fingerprint: fp})
		req := newBulkRequest(10)
		req.Cursor = token
		_, err := srv.BulkCheck(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code=%v want InvalidArgument (err=%v)", status.Code(err), err)
		}
	})

	t.Run("different contents same size", func(t *testing.T) {
		other := newBulkRequest(10)
		other.Items[0].Entity.Id = "doc-changed"
		fp := bulkBatchFingerprint(other)
		token := encodeBulkCursor(&bulkCursorPayload{Version: bulkCursorVersion, TenantID: "t1", Total: 10, Offset: 0, Fingerprint: fp})
		req := newBulkRequest(10)
		req.Cursor = token
		_, err := srv.BulkCheck(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code=%v want InvalidArgument (err=%v)", status.Code(err), err)
		}
	})
}

// TestBulkCheckDeadlineSliceReturnsCursor verifies that a call whose deadline
// cuts processing short returns a partial page with a cursor and no error;
// continuing with fresh contexts converges to the full deterministic result.
func TestBulkCheckDeadlineSliceReturnsCursor(t *testing.T) {
	inv := &scriptedBulkInvoker{delay: 5 * time.Millisecond}
	srv := NewPermissionServer(inv)
	req := newBulkRequest(3_000)

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	resp, err := srv.BulkCheck(ctx, req)
	if err != nil {
		t.Fatalf("deadline-sliced BulkCheck must return partial response, got error: %v", err)
	}

	merged := make([]*v1.PermissionCheckResponse, resp.GetTotalCount())
	for i, result := range resp.GetResults() {
		merged[int(resp.GetStartIndex())+i] = result
	}

	if !resp.GetCompleted() {
		if resp.GetNextCursor() == "" {
			t.Fatal("partial deadline-sliced response must carry a cursor")
		}
		req.Cursor = resp.GetNextCursor()
		rest := followBulkCursor(t, srv, req)
		for i, result := range rest {
			if merged[i] == nil {
				merged[i] = result
			}
		}
	} else {
		t.Log("deadline did not trigger slicing on this run; full result returned")
	}

	for i, result := range merged {
		if result == nil {
			t.Fatalf("index %d missing after continuation", i)
		}
	}
	assertMergedMatchesScripted(t, merged)
}
