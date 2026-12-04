package snapshot_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/status"

	"github.com/Permify/permify/internal/engines"
	"github.com/Permify/permify/internal/invoke"
	"github.com/Permify/permify/internal/snapshot"
	"github.com/Permify/permify/internal/storage"
	MMRepository "github.com/Permify/permify/internal/storage/memory"
	"github.com/Permify/permify/internal/storage/memory/migrations"
	"github.com/Permify/permify/pkg/database"
	dbmemory "github.com/Permify/permify/pkg/database/memory"
	"github.com/Permify/permify/pkg/dsl/compiler"
	"github.com/Permify/permify/pkg/dsl/parser"
	base "github.com/Permify/permify/pkg/pb/base/v1"
)

const acceptanceSchema = `
entity user {}

entity document {
    relation admin @user
    relation editor @user
    relation viewer @user

    permission view = editor or viewer or admin
    permission edit = editor or admin
}
`

const reducedSchema = `
entity user {}

entity document {
    relation viewer @user

    permission view = viewer
}
`

const restoredSchema = acceptanceSchema

type harness struct {
	t        *testing.T
	ctx      context.Context
	memDB    *dbmemory.Memory
	dr       storage.DataReader
	dw       storage.DataWriter
	sr       storage.SchemaReader
	sw       storage.SchemaWriter
	repo     snapshot.Repository
	service  *snapshot.Service
	invoker  invoke.Invoker
	tenantID string
}

func newHarness(t *testing.T, tenantID string) *harness {
	t.Helper()
	ctx := context.Background()
	memDB, err := dbmemory.New(migrations.Schema)
	if err != nil {
		t.Fatalf("create memory db: %v", err)
	}
	t.Cleanup(func() { _ = memDB.Close() })

	dr := MMRepository.NewDataReader(memDB)
	dw := MMRepository.NewDataWriter(memDB)
	sr := MMRepository.NewSchemaReader(memDB)
	sw := MMRepository.NewSchemaWriter(memDB)
	repo := MMRepository.NewSnapshotRepository(memDB)
	svc := snapshot.NewService(repo, dr, dw, sr, nil)

	checkEngine := engines.NewCheckEngine(sr, dr)
	expandEngine := engines.NewExpandEngine(sr, dr)
	lookupEngine := engines.NewLookupEngine(checkEngine, sr, dr)
	subjectEngine := engines.NewSubjectPermission(checkEngine, sr)
	inv := invoke.NewDirectInvoker(sr, dr, checkEngine, expandEngine, lookupEngine, subjectEngine)
	checkEngine.SetInvoker(inv)

	return &harness{
		t: t, ctx: ctx, memDB: memDB, dr: dr, dw: dw, sr: sr, sw: sw,
		repo: repo, service: svc, invoker: inv, tenantID: tenantID,
	}
}

func (h *harness) writeSchema(dsl string) string {
	h.t.Helper()
	sch, err := parser.NewParser(dsl).Parse()
	if err != nil {
		h.t.Fatalf("parse schema: %v", err)
	}
	if _, _, err = compiler.NewCompiler(true, sch).Compile(); err != nil {
		h.t.Fatalf("compile schema: %v", err)
	}
	version := "ver-" + time.Now().Format("20060102T150405.000000000") + "-" + h.tenantID
	defs := make([]storage.SchemaDefinition, 0, len(sch.Statements))
	for _, st := range sch.Statements {
		defs = append(defs, storage.SchemaDefinition{
			TenantID:             h.tenantID,
			Version:              version,
			Name:                 st.GetName(),
			SerializedDefinition: []byte(st.String()),
		})
	}
	if err = h.sw.WriteSchema(h.ctx, defs); err != nil {
		h.t.Fatalf("write schema: %v", err)
	}
	return version
}

func (h *harness) writeTuples(tuples ...*base.Tuple) {
	h.t.Helper()
	_, err := h.dw.Write(h.ctx, h.tenantID, database.NewTupleCollection(tuples...), database.NewAttributeCollection())
	if err != nil {
		h.t.Fatalf("write tuples: %v", err)
	}
}

func tuple(entityType, entityID, relation, subjectType, subjectID string) *base.Tuple {
	return &base.Tuple{
		Entity:   &base.Entity{Type: entityType, Id: entityID},
		Relation: relation,
		Subject:  &base.Subject{Type: subjectType, Id: subjectID},
	}
}

// checkKey identifies one authorization probe in the acceptance matrix.
type checkKey struct {
	entityID   string
	permission string
	subjectID  string
}

func (h *harness) check(k checkKey) base.CheckResult {
	h.t.Helper()
	resp, err := h.invoker.Check(h.ctx, &base.PermissionCheckRequest{
		TenantId:   h.tenantID,
		Entity:     &base.Entity{Type: "document", Id: k.entityID},
		Permission: k.permission,
		Subject:    &base.Subject{Type: "user", Id: k.subjectID},
		Metadata:   &base.PermissionCheckRequestMetadata{Depth: 20},
	})
	if err != nil {
		h.t.Fatalf("check %+v: %v", k, err)
	}
	return resp.GetCan()
}

func acceptanceMatrix() []checkKey {
	return []checkKey{
		{entityID: "doc1", permission: "view", subjectID: "alice"},
		{entityID: "doc1", permission: "edit", subjectID: "alice"},
		{entityID: "doc1", permission: "view", subjectID: "bob"},
		{entityID: "doc1", permission: "edit", subjectID: "bob"},
		{entityID: "doc2", permission: "view", subjectID: "bob"},
		{entityID: "doc2", permission: "edit", subjectID: "alice"},
		{entityID: "doc2", permission: "view", subjectID: "alice"},
	}
}

func (h *harness) matrixResults(keys []checkKey) map[checkKey]base.CheckResult {
	out := make(map[checkKey]base.CheckResult, len(keys))
	for _, k := range keys {
		out[k] = h.check(k)
	}
	return out
}

func TestSnapshotRollbackAfterThreeMistakes(t *testing.T) {
	h := newHarness(t, "tenant-accept-66790")
	h.writeSchema(acceptanceSchema)

	// The known-good state at time T0.
	h.writeTuples(
		tuple("document", "doc1", "editor", "user", "alice"),
		tuple("document", "doc1", "viewer", "user", "bob"),
		tuple("document", "doc2", "viewer", "user", "bob"),
	)

	keys := acceptanceMatrix()
	before := h.matrixResults(keys)
	if before[checkKey{entityID: "doc1", permission: "edit", subjectID: "alice"}] != base.CheckResult_CHECK_RESULT_ALLOWED {
		t.Fatal("precondition: alice should edit doc1 at T0")
	}
	if before[checkKey{entityID: "doc1", permission: "edit", subjectID: "bob"}] != base.CheckResult_CHECK_RESULT_DENIED {
		t.Fatal("precondition: bob should not edit doc1 at T0")
	}

	// Capture the good point-in-time snapshot.
	createResp, err := h.service.Create(h.ctx, &base.CreateSnapshotRequest{
		TenantId:    h.tenantID,
		Name:        "known-good",
		Description: "state before the three mistaken edits",
		Actor:       "acceptance-test",
		RequestId:   "req-t0",
	})
	if err != nil {
		t.Fatalf("create snapshot: %v", err)
	}
	goodSnapshot := createResp.GetSnapshot()
	if goodSnapshot.GetTupleCount() != 3 || goodSnapshot.GetAttributeCount() != 0 {
		t.Fatalf("unexpected snapshot counts: tuples=%d attrs=%d", goodSnapshot.GetTupleCount(), goodSnapshot.GetAttributeCount())
	}
	if goodSnapshot.GetChecksum() == "" || goodSnapshot.GetId() == "" {
		t.Fatalf("snapshot missing id/checksum: %+v", goodSnapshot)
	}

	// Mistake 1: grant alice editor on doc2 (unauthorized change).
	h.writeTuples(tuple("document", "doc2", "editor", "user", "alice"))
	// Mistake 2: delete alice's editor on doc1 (destructive change).
	_, err = h.dw.Delete(h.ctx, h.tenantID,
		&base.TupleFilter{
			Entity:   &base.EntityFilter{Type: "document", Ids: []string{"doc1"}},
			Relation: "editor",
			Subject:  &base.SubjectFilter{Type: "user", Ids: []string{"alice"}},
		},
		&base.AttributeFilter{},
	)
	if err != nil {
		t.Fatalf("mistake2 delete: %v", err)
	}
	// Mistake 3: grant bob editor on doc1 (another wrong grant).
	h.writeTuples(tuple("document", "doc1", "editor", "user", "bob"))

	afterMistakes := h.matrixResults(keys)
	if afterMistakes[checkKey{entityID: "doc2", permission: "edit", subjectID: "alice"}] != base.CheckResult_CHECK_RESULT_ALLOWED {
		t.Fatal("mistake1 did not take effect: alice should now edit doc2")
	}
	if afterMistakes[checkKey{entityID: "doc1", permission: "edit", subjectID: "alice"}] != base.CheckResult_CHECK_RESULT_DENIED {
		t.Fatal("mistake2 did not take effect: alice should no longer edit doc1")
	}
	if afterMistakes[checkKey{entityID: "doc1", permission: "edit", subjectID: "bob"}] != base.CheckResult_CHECK_RESULT_ALLOWED {
		t.Fatal("mistake3 did not take effect: bob should now edit doc1")
	}

	// Pre-rollback compatibility validation must pass against the unchanged schema.
	validateResp, err := h.service.Validate(h.ctx, h.tenantID, goodSnapshot.GetId())
	if err != nil {
		t.Fatalf("validate rollback: %v", err)
	}
	if !validateResp.GetReport().GetCompatible() {
		t.Fatalf("expected compatible report, got issues: %+v", validateResp.GetReport().GetIssues())
	}

	// Roll back to the T0 snapshot, with an automatic safety snapshot.
	rollbackResp, err := h.service.Rollback(h.ctx, &base.RollbackSnapshotRequest{
		TenantId:             h.tenantID,
		SnapshotId:           goodSnapshot.GetId(),
		Actor:                "acceptance-test",
		Reason:               "revert three mistaken edits",
		RequestId:            "req-rollback-1",
		CreateSafetySnapshot: boolPtr(true),
	})
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if rollbackResp.GetRestoredTuples() != 3 {
		t.Fatalf("expected 3 restored tuples, got %d", rollbackResp.GetRestoredTuples())
	}
	if rollbackResp.GetAuditEventId() == "" {
		t.Fatal("rollback response missing audit event id")
	}
	if rollbackResp.GetSafetySnapshotId() == "" {
		t.Fatal("expected an automatic safety snapshot id")
	}
	if rollbackResp.GetNewSnapToken() == "" {
		t.Fatal("rollback response missing new snap token")
	}

	// The authorization results must be exactly those observed at T0.
	restored := h.matrixResults(keys)
	for _, k := range keys {
		if restored[k] != before[k] {
			t.Errorf("check mismatch after rollback for %+v: at T0=%v after rollback=%v (after mistakes=%v)",
				k, before[k], restored[k], afterMistakes[k])
		}
	}

	// The stored relationship set must be exactly the snapshot set.
	collection, _, err := h.dr.ReadRelationships(h.ctx, h.tenantID,
		&base.TupleFilter{Entity: &base.EntityFilter{Type: "document"}}, "",
		database.NewPagination(database.Size(100)))
	if err != nil {
		t.Fatalf("read relationships: %v", err)
	}
	if len(collection.GetTuples()) != 3 {
		t.Fatalf("expected exactly 3 tuples after rollback, got %d: %+v", len(collection.GetTuples()), collection.GetTuples())
	}

	// The rollback must leave an audit trail.
	auditResp, err := h.service.ListAudit(h.ctx, &base.ListAuditEventsRequest{
		TenantId: h.tenantID,
		PageSize: 100,
	})
	if err != nil {
		t.Fatalf("list audit: %v", err)
	}
	var rollbackEvent *base.AuditEvent
	var createdEvent *base.AuditEvent
	for _, event := range auditResp.GetAuditEvents() {
		switch event.GetEventType() {
		case snapshot.EventRollback:
			if event.GetSnapshotId() == goodSnapshot.GetId() && event.GetStatus() == snapshot.StatusSuccess {
				rollbackEvent = event
			}
		case snapshot.EventCreated:
			if event.GetSnapshotId() == goodSnapshot.GetId() {
				createdEvent = event
			}
		}
	}
	if rollbackEvent == nil {
		t.Fatalf("missing successful rollback audit event for snapshot %s; events: %+v", goodSnapshot.GetId(), auditResp.GetAuditEvents())
	}
	if rollbackEvent.GetActor() != "acceptance-test" {
		t.Errorf("audit actor = %q, want acceptance-test", rollbackEvent.GetActor())
	}
	if rollbackEvent.GetRequestId() != "req-rollback-1" {
		t.Errorf("audit request_id = %q, want req-rollback-1", rollbackEvent.GetRequestId())
	}
	if rollbackEvent.GetSafetySnapshotId() != rollbackResp.GetSafetySnapshotId() {
		t.Errorf("audit safety_snapshot_id=%q does not match response %q", rollbackEvent.GetSafetySnapshotId(), rollbackResp.GetSafetySnapshotId())
	}
	if !strings.Contains(rollbackEvent.GetDetail(), `"restored_tuples":3`) {
		t.Errorf("audit detail missing restored counts: %s", rollbackEvent.GetDetail())
	}
	if createdEvent == nil {
		t.Error("missing snapshot.created audit event")
	}

	// The automatic safety snapshot must be listed and usable to undo the rollback.
	listResp, err := h.service.List(h.ctx, &base.ListSnapshotsRequest{TenantId: h.tenantID, PageSize: 100})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	var safety *base.Snapshot
	for _, s := range listResp.GetSnapshots() {
		if s.GetId() == rollbackResp.GetSafetySnapshotId() {
			safety = s
		}
	}
	if safety == nil {
		t.Fatal("safety snapshot not listed")
	}
	if safety.GetKind() != snapshot.KindPreRollback {
		t.Errorf("safety snapshot kind = %q, want %q", safety.GetKind(), snapshot.KindPreRollback)
	}
}

func TestRollbackCompatibilityGate(t *testing.T) {
	h := newHarness(t, "tenant-compat-66790")
	h.writeSchema(acceptanceSchema)
	h.writeTuples(tuple("document", "doc1", "editor", "user", "alice"))

	createResp, err := h.service.Create(h.ctx, &base.CreateSnapshotRequest{
		TenantId: h.tenantID, Name: "with-editor", Actor: "compat-test",
	})
	if err != nil {
		t.Fatalf("create snapshot: %v", err)
	}
	snapID := createResp.GetSnapshot().GetId()

	// A later schema version removes the editor relation.
	h.writeSchema(reducedSchema)

	reportResp, err := h.service.Validate(h.ctx, h.tenantID, snapID)
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	report := reportResp.GetReport()
	if report.GetCompatible() {
		t.Fatalf("expected incompatibility after editor relation removed; issues=%+v", report.GetIssues())
	}
	foundRelationIssue := false
	for _, issue := range report.GetIssues() {
		if issue.GetSeverity() == snapshot.SeverityError && issue.GetRelation() == "editor" {
			foundRelationIssue = true
		}
	}
	if !foundRelationIssue {
		t.Fatalf("expected an ERROR issue for missing editor relation, got %+v", report.GetIssues())
	}

	// Rollback must be refused and must not mutate data.
	_, err = h.service.Rollback(h.ctx, &base.RollbackSnapshotRequest{
		TenantId: h.tenantID, SnapshotId: snapID, Actor: "compat-test",
	})
	if err == nil {
		t.Fatal("expected rollback to be rejected for incompatible snapshot")
	}
	if code := int(status.Code(err)); code != 9 && code != 3 { // FailedPrecondition(9) or InvalidArgument(3)
		t.Fatalf("expected FailedPrecondition/InvalidArgument, got code=%d err=%v", code, err)
	}

	collection, _, err := h.dr.ReadRelationships(h.ctx, h.tenantID,
		&base.TupleFilter{Entity: &base.EntityFilter{Type: "document"}}, "",
		database.NewPagination(database.Size(100)))
	if err != nil {
		t.Fatalf("read after rejected rollback: %v", err)
	}
	if len(collection.GetTuples()) != 1 {
		t.Fatalf("rejected rollback mutated data: got %d tuples", len(collection.GetTuples()))
	}

	auditResp, err := h.service.ListAudit(h.ctx, &base.ListAuditEventsRequest{
		TenantId: h.tenantID, EventType: snapshot.EventRollbackRejected, PageSize: 100,
	})
	if err != nil {
		t.Fatalf("list rejected audit: %v", err)
	}
	if len(auditResp.GetAuditEvents()) != 1 || auditResp.GetAuditEvents()[0].GetSnapshotId() != snapID {
		t.Fatalf("expected one rollback_rejected audit event for %s, got %+v", snapID, auditResp.GetAuditEvents())
	}

	// Restore a compatible schema version; the same snapshot can now roll back.
	h.writeSchema(restoredSchema)
	rollbackResp, err := h.service.Rollback(h.ctx, &base.RollbackSnapshotRequest{
		TenantId: h.tenantID, SnapshotId: snapID, Actor: "compat-test",
	})
	if err != nil {
		t.Fatalf("rollback after schema restored: %v", err)
	}
	if rollbackResp.GetRestoredTuples() != 1 || rollbackResp.GetAuditEventId() == "" {
		t.Fatalf("unexpected rollback response: %+v", rollbackResp)
	}
	check := h.check(checkKey{entityID: "doc1", permission: "edit", subjectID: "alice"})
	if check != base.CheckResult_CHECK_RESULT_ALLOWED {
		t.Fatalf("expected alice edit doc1 allowed after rollback, got %v", check)
	}
}

func TestSnapshotListPaginationAndDelete(t *testing.T) {
	h := newHarness(t, "tenant-paging-66790")
	h.writeSchema(acceptanceSchema)

	var firstID string
	for i := 0; i < 3; i++ {
		resp, err := h.service.Create(h.ctx, &base.CreateSnapshotRequest{
			TenantId: h.tenantID, Name: "snap", Actor: "paging-test",
		})
		if err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
		if i == 0 {
			firstID = resp.GetSnapshot().GetId()
		}
		// Ensure distinct created_at ordering.
		time.Sleep(2 * time.Millisecond)
	}

	page1, err := h.service.List(h.ctx, &base.ListSnapshotsRequest{TenantId: h.tenantID, PageSize: 2})
	if err != nil {
		t.Fatalf("list page1: %v", err)
	}
	if len(page1.GetSnapshots()) != 2 || page1.GetContinuousToken() == "" {
		t.Fatalf("expected 2 snapshots and next token, got %d token=%q", len(page1.GetSnapshots()), page1.GetContinuousToken())
	}
	page2, err := h.service.List(h.ctx, &base.ListSnapshotsRequest{
		TenantId: h.tenantID, PageSize: 2, ContinuousToken: page1.GetContinuousToken(),
	})
	if err != nil {
		t.Fatalf("list page2: %v", err)
	}
	if len(page2.GetSnapshots()) != 1 || page2.GetContinuousToken() != "" {
		t.Fatalf("expected 1 snapshot on last page and empty token, got %d token=%q", len(page2.GetSnapshots()), page2.GetContinuousToken())
	}

	if _, err := h.service.Get(h.ctx, h.tenantID, firstID); err != nil {
		t.Fatalf("get snapshot: %v", err)
	}
	if _, err := h.service.Get(h.ctx, h.tenantID, "does-not-exist"); err == nil {
		t.Fatal("expected NotFound for missing snapshot")
	}

	delResp, err := h.service.Delete(h.ctx, &base.DeleteSnapshotRequest{
		TenantId: h.tenantID, SnapshotId: firstID, Actor: "paging-test",
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if !delResp.GetDeleted() || delResp.GetAuditEventId() == "" {
		t.Fatalf("unexpected delete response: %+v", delResp)
	}
	if _, err := h.service.Get(h.ctx, h.tenantID, firstID); err == nil {
		t.Fatal("expected snapshot to be gone after delete")
	}
}

func boolPtr(v bool) *bool { return &v }
