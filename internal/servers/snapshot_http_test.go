package servers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	gwruntime "github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/Permify/permify/internal/snapshot"
	MMRepository "github.com/Permify/permify/internal/storage/memory"
	"github.com/Permify/permify/internal/storage/memory/migrations"
	"github.com/Permify/permify/pkg/database"
	dbmemory "github.com/Permify/permify/pkg/database/memory"
	v1 "github.com/Permify/permify/pkg/pb/base/v1"
)

const httpTestSchema = `
entity user {}

entity document {
    relation editor @user
    permission edit = editor
}
`

func newSnapshotHTTPMux(t *testing.T) (*gwruntime.ServeMux, *snapshot.Service) {
	t.Helper()
	ctx := context.Background()
	memDB, err := dbmemory.New(migrations.Schema)
	if err != nil {
		t.Fatalf("memdb: %v", err)
	}
	t.Cleanup(func() { _ = memDB.Close() })

	dr := MMRepository.NewDataReader(memDB)
	dw := MMRepository.NewDataWriter(memDB)
	sr := MMRepository.NewSchemaReader(memDB)
	sw := MMRepository.NewSchemaWriter(memDB)
	repo := MMRepository.NewSnapshotRepository(memDB)
	svc := snapshot.NewService(repo, dr, dw, sr, nil)

	// Seed a schema through the real schema server.
	schemaServer := NewSchemaServer(sw, sr)
	if _, err := schemaServer.Write(ctx, &v1.SchemaWriteRequest{TenantId: "t1", Schema: httpTestSchema}); err != nil {
		t.Fatalf("write schema: %v", err)
	}
	if _, err := dw.Write(ctx, "t1",
		database.NewTupleCollection(&v1.Tuple{
			Entity:   &v1.Entity{Type: "document", Id: "doc1"},
			Relation: "editor",
			Subject:  &v1.Subject{Type: "user", Id: "alice"},
		}),
		database.NewAttributeCollection()); err != nil {
		t.Fatalf("write tuple: %v", err)
	}

	mux := gwruntime.NewServeMux(
		gwruntime.WithMarshalerOption(gwruntime.MIMEWildcard, &gwruntime.HTTPBodyMarshaler{
			Marshaler: &gwruntime.JSONPb{
				MarshalOptions:   protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true},
				UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: true},
			},
		}),
	)
	if err := v1.RegisterSnapshotServiceHandlerServer(ctx, mux, NewSnapshotServer(svc)); err != nil {
		t.Fatalf("register snapshot handler: %v", err)
	}
	return mux, svc
}

func serveJSON(t *testing.T, mux *gwruntime.ServeMux, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	var parsed map[string]any
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
			t.Fatalf("decode response %q: %v", rec.Body.String(), err)
		}
	}
	return rec.Code, parsed
}

func TestSnapshotHTTPEndpointsRoundTrip(t *testing.T) {
	mux, _ := newSnapshotHTTPMux(t)

	// Create snapshot over REST with snake_case JSON.
	status, resp := serveJSON(t, mux, http.MethodPost, "/v1/tenants/t1/snapshots", map[string]any{
		"name":  "http-good",
		"actor": "http-test",
	})
	if status != http.StatusOK {
		t.Fatalf("create snapshot status=%d body=%v", status, resp)
	}
	snap, ok := resp["snapshot"].(map[string]any)
	if !ok {
		t.Fatalf("missing snapshot object: %v", resp)
	}
	snapID, _ := snap["id"].(string)
	if snapID == "" {
		t.Fatalf("missing snapshot id: %v", snap)
	}
	if snap["tuple_count"] != "1" {
		t.Fatalf("expected tuple_count=1 (protojson string), got %v", snap["tuple_count"])
	}
	if snap["kind"] != "manual" {
		t.Fatalf("expected kind manual, got %v", snap["kind"])
	}

	// List snapshots.
	status, listResp := serveJSON(t, mux, http.MethodGet, "/v1/tenants/t1/snapshots?page_size=10", nil)
	if status != http.StatusOK {
		t.Fatalf("list status=%d body=%v", status, listResp)
	}
	snaps, _ := listResp["snapshots"].([]any)
	if len(snaps) != 1 {
		t.Fatalf("expected 1 snapshot, got %d (%v)", len(snaps), listResp)
	}

	// Get single snapshot.
	status, getResp := serveJSON(t, mux, http.MethodGet, "/v1/tenants/t1/snapshots/"+snapID, nil)
	if status != http.StatusOK || getResp["snapshot"] == nil {
		t.Fatalf("get status=%d body=%v", status, getResp)
	}

	// Validate compatibility.
	status, valResp := serveJSON(t, mux, http.MethodPost, "/v1/tenants/t1/snapshots/"+snapID+"/validate", map[string]any{})
	if status != http.StatusOK {
		t.Fatalf("validate status=%d body=%v", status, valResp)
	}
	report, _ := valResp["report"].(map[string]any)
	if report["compatible"] != true {
		t.Fatalf("expected compatible report: %v", report)
	}

	// Rollback with safety snapshot.
	status, rbResp := serveJSON(t, mux, http.MethodPost, "/v1/tenants/t1/snapshots/"+snapID+"/rollback", map[string]any{
		"actor":                  "http-test",
		"create_safety_snapshot": true,
	})
	if status != http.StatusOK {
		t.Fatalf("rollback status=%d body=%v", status, rbResp)
	}
	if rbResp["restored_tuples"] != "1" {
		t.Fatalf("expected restored_tuples=1, got %v", rbResp["restored_tuples"])
	}
	if rbResp["audit_event_id"] == "" || rbResp["safety_snapshot_id"] == "" {
		t.Fatalf("rollback missing audit/safety ids: %v", rbResp)
	}

	// Audit events endpoint.
	status, auditResp := serveJSON(t, mux, http.MethodGet, "/v1/tenants/t1/audit-events?page_size=50", nil)
	if status != http.StatusOK {
		t.Fatalf("audit list status=%d body=%v", status, auditResp)
	}
	events, _ := auditResp["audit_events"].([]any)
	if len(events) < 2 { // snapshot.created + snapshot.rollback
		t.Fatalf("expected at least 2 audit events, got %d (%v)", len(events), auditResp)
	}

	// Missing snapshot -> 404.
	status, missingResp := serveJSON(t, mux, http.MethodGet, "/v1/tenants/t1/snapshots/snap_does_not_exist", nil)
	if status != http.StatusNotFound {
		t.Fatalf("expected 404 for missing snapshot, got %d body=%v", status, missingResp)
	}
}

func TestSnapshotHTTPDeleteAndMissing(t *testing.T) {
	mux, _ := newSnapshotHTTPMux(t)

	_, resp := serveJSON(t, mux, http.MethodPost, "/v1/tenants/t1/snapshots", map[string]any{"name": "s"})
	snapID := resp["snapshot"].(map[string]any)["id"].(string)

	// Replace the schema with one that drops the editor relation by writing a
	// reduced schema through the schema server-backed path is not exposed on
	// this mux, so validate the gate directly via the service-level behavior
	// is covered in internal/snapshot tests. Here we only assert the route
	// returns 404 for an unknown snapshot rollback.
	status, errResp := serveJSON(t, mux, http.MethodPost, "/v1/tenants/t1/snapshots/snap_nope/rollback", map[string]any{})
	if status != http.StatusNotFound {
		t.Fatalf("expected 404 for rollback of missing snapshot, got %d body=%v", status, errResp)
	}

	// Delete route.
	status, delResp := serveJSON(t, mux, http.MethodDelete, "/v1/tenants/t1/snapshots/"+snapID, nil)
	if status != http.StatusOK || delResp["deleted"] != true {
		t.Fatalf("delete status=%d body=%v", status, delResp)
	}
	status, _ = serveJSON(t, mux, http.MethodGet, "/v1/tenants/t1/snapshots/"+snapID, nil)
	if status != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", status)
	}
}
