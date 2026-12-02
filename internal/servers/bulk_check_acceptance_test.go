package servers

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rs/xid"

	"github.com/Permify/permify/internal/config"
	"github.com/Permify/permify/internal/engines"
	"github.com/Permify/permify/internal/factories"
	"github.com/Permify/permify/internal/invoke"
	"github.com/Permify/permify/internal/storage"
	"github.com/Permify/permify/pkg/database"
	"github.com/Permify/permify/pkg/dsl/compiler"
	"github.com/Permify/permify/pkg/dsl/parser"
	v1 "github.com/Permify/permify/pkg/pb/base/v1"
	"github.com/Permify/permify/pkg/token"
	"github.com/Permify/permify/pkg/tuple"
)

// acceptanceSchema is a small but real authorization model: doc owners may
// read the document.
const acceptanceSchema = `
	entity user {}

	entity doc {
		relation owner @user

		permission read = owner
	}
`

// acceptanceFixture wires a real memory-backed Permify engine and seeds
// doc:i#owner@user:1 for every index divisible by three.
type acceptanceFixture struct {
	server  *PermissionServer
	invoker invoke.Invoker
}

func newAcceptanceFixture(t *testing.T, maxItems int) *acceptanceFixture {
	t.Helper()

	db, err := factories.DatabaseFactory(config.Database{Engine: "memory"})
	if err != nil {
		t.Fatalf("database factory: %v", err)
	}

	sch, err := parser.NewParser(acceptanceSchema).Parse()
	if err != nil {
		t.Fatalf("parse schema: %v", err)
	}
	if _, _, err := compiler.NewCompiler(false, sch).Compile(); err != nil {
		t.Fatalf("compile schema: %v", err)
	}
	version := xid.New().String()
	definitions := make([]storage.SchemaDefinition, 0, len(sch.Statements))
	for _, statement := range sch.Statements {
		definitions = append(definitions, storage.SchemaDefinition{
			TenantID:             "t1",
			Version:              version,
			Name:                 statement.GetName(),
			SerializedDefinition: []byte(statement.String()),
		})
	}

	schemaWriter := factories.SchemaWriterFactory(db)
	if err := schemaWriter.WriteSchema(context.Background(), definitions); err != nil {
		t.Fatalf("write schema: %v", err)
	}

	schemaReader := factories.SchemaReaderFactory(db)
	dataReader := factories.DataReaderFactory(db)
	dataWriter := factories.DataWriterFactory(db)

	tuples := make([]*v1.Tuple, 0, maxItems/3+1)
	for i := 0; i < maxItems; i += 3 {
		relationship, err := tuple.Tuple(fmt.Sprintf("doc:%d#owner@user:1", i))
		if err != nil {
			t.Fatalf("build tuple for %d: %v", i, err)
		}
		tuples = append(tuples, relationship)
	}
	if _, err := dataWriter.Write(context.Background(), "t1", database.NewTupleCollection(tuples...), database.NewAttributeCollection()); err != nil {
		t.Fatalf("write relationships: %v", err)
	}

	checkEngine := engines.NewCheckEngine(schemaReader, dataReader)
	inv := invoke.NewDirectInvoker(schemaReader, dataReader, checkEngine, nil, nil, nil)
	checkEngine.SetInvoker(inv)

	return &acceptanceFixture{
		server:  NewPermissionServer(inv),
		invoker: inv,
	}
}

func acceptanceCheckRequest(i int) *v1.PermissionCheckRequest {
	return &v1.PermissionCheckRequest{
		TenantId:   "t1",
		Entity:     &v1.Entity{Type: "doc", Id: fmt.Sprintf("%d", i)},
		Subject:    &v1.Subject{Type: "user", Id: "1"},
		Permission: "read",
		Metadata: &v1.PermissionCheckRequestMetadata{
			SnapToken:     token.NewNoopToken().Encode().String(),
			SchemaVersion: "",
			Depth:         20,
		},
	}
}

func acceptanceBulkRequest(n int) *v1.PermissionBulkCheckRequest {
	items := make([]*v1.PermissionBulkCheckRequestItem, n)
	for i := 0; i < n; i++ {
		req := acceptanceCheckRequest(i)
		items[i] = &v1.PermissionBulkCheckRequestItem{
			Entity:     req.GetEntity(),
			Permission: req.GetPermission(),
			Subject:    req.GetSubject(),
		}
	}
	return &v1.PermissionBulkCheckRequest{
		TenantId: "t1",
		Metadata: &v1.PermissionCheckRequestMetadata{
			SnapToken: token.NewNoopToken().Encode().String(),
			Depth:     20,
		},
		Items: items,
	}
}

// expectedPerItem runs the baseline one-by-one Check calls exactly as a
// caller comparing BulkCheck against the existing Check API would.
func (f *acceptanceFixture) expectedPerItem(t *testing.T, n int) []v1.CheckResult {
	t.Helper()
	expected := make([]v1.CheckResult, n)
	for i := 0; i < n; i++ {
		resp, err := f.invoker.Check(context.Background(), acceptanceCheckRequest(i))
		if err != nil {
			t.Fatalf("per-item check %d failed: %v", i, err)
		}
		expected[i] = resp.GetCan()
	}
	return expected
}

func assertResultsEqualExpected(t *testing.T, results []*v1.PermissionCheckResponse, expected []v1.CheckResult) {
	t.Helper()
	if len(results) != len(expected) {
		t.Fatalf("result count=%d want %d", len(results), len(expected))
	}
	for i := range expected {
		if results[i] == nil {
			t.Fatalf("missing result at index %d", i)
		}
		if results[i].GetCan() != expected[i] {
			t.Fatalf("index %d: bulk can=%v, per-item can=%v", i, results[i].GetCan(), expected[i])
		}
	}
}

// TestBulkCheckRealEngineConcurrentSafety runs a moderately sized batch through
// the real engine with high concurrency; it is primarily meant to be executed
// under `go test -race` to prove the shared request metadata is not mutated
// concurrently.
func TestBulkCheckRealEngineConcurrentSafety(t *testing.T) {
	const n = 500
	fixture := newAcceptanceFixture(t, n)
	expected := fixture.expectedPerItem(t, n)

	oneShot := acceptanceBulkRequest(n)
	oneShot.Concurrency = 32
	oneShot.ShardSize = 64
	resp, err := fixture.server.BulkCheck(context.Background(), oneShot)
	if err != nil {
		t.Fatalf("one-shot bulk failed: %v", err)
	}
	assertResultsEqualExpected(t, resp.GetResults(), expected)

	paged := acceptanceBulkRequest(n)
	paged.PageSize = 64
	paged.Concurrency = 32
	paged.ShardSize = 64
	merged := followBulkCursor(t, fixture.server, paged)
	assertResultsEqualExpected(t, merged, expected)
}

// TestBulkCheckAcceptanceThreeScales is the acceptance gate required by the
// task: at three batch sizes the bulk path must finish without a timeout and
// its results must match one-by-one Check calls; when paging is forced, the
// unfinished suffix must be reachable through the returned cursor and the
// merged result must still match.
func TestBulkCheckAcceptanceThreeScales(t *testing.T) {
	scales := []int{1_000, 5_000, 20_000}
	fixture := newAcceptanceFixture(t, scales[len(scales)-1])

	for _, n := range scales {
		t.Run(fmt.Sprintf("one-shot-%d", n), func(t *testing.T) {
			expected := fixture.expectedPerItem(t, n)
			req := acceptanceBulkRequest(n)

			start := time.Now()
			resp, err := fixture.server.BulkCheck(context.Background(), req)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("one-shot BulkCheck failed at scale %d: %v", n, err)
			}
			t.Logf("scale=%d one-shot elapsed=%s results=%d completed=%v", n, elapsed, len(resp.GetResults()), resp.GetCompleted())
			if !resp.GetCompleted() || resp.GetNextCursor() != "" {
				t.Fatalf("one-shot call should complete the whole batch, got completed=%v cursor=%q", resp.GetCompleted(), resp.GetNextCursor())
			}
			if elapsed > 60*time.Second {
				t.Fatalf("one-shot bulk check took %s, expected well under the timeout budget", elapsed)
			}
			assertResultsEqualExpected(t, resp.GetResults(), expected)
		})

		t.Run(fmt.Sprintf("cursor-pages-%d", n), func(t *testing.T) {
			expected := fixture.expectedPerItem(t, n)
			req := acceptanceBulkRequest(n)
			req.PageSize = 377
			req.ShardSize = 256
			req.Concurrency = 16

			start := time.Now()
			merged := followBulkCursor(t, fixture.server, req)
			elapsed := time.Since(start)
			t.Logf("scale=%d cursor-paged elapsed=%s pages merged=%d", n, elapsed, len(merged))
			if elapsed > 60*time.Second {
				t.Fatalf("cursor-paged bulk check took %s", elapsed)
			}
			assertResultsEqualExpected(t, merged, expected)
		})
	}
}
