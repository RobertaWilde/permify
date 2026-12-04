package snapshot

import (
	"strings"

	"github.com/Permify/permify/internal/validation"
	base "github.com/Permify/permify/pkg/pb/base/v1"
)

// maxIssuesPerReport bounds the number of detailed issues returned in a
// compatibility report. The checked counts always cover the whole snapshot.
const maxIssuesPerReport = 100

// ValidateAgainstSchema checks every tuple and attribute in the snapshot
// payload against the given (current) schema definition. Structural problems
// are reported as ERROR issues and make the report incompatible; a schema
// version drift without structural problems is reported as a WARNING.
func ValidateAgainstSchema(current *base.SchemaDefinition, currentVersion, snapshotVersion string, data *base.SnapshotData) *base.RollbackCompatibilityReport {
	report := &base.RollbackCompatibilityReport{
		Compatible:            true,
		CurrentSchemaVersion:  currentVersion,
		SnapshotSchemaVersion: snapshotVersion,
		TuplesChecked:         uint64(len(data.GetTuples())),
		AttributesChecked:     uint64(len(data.GetAttributes())),
	}

	if currentVersion != "" && snapshotVersion != "" && currentVersion != snapshotVersion {
		report.Issues = append(report.Issues, &base.SnapshotCompatibilityIssue{
			Severity: SeverityWarning,
			Code:     "SCHEMA_VERSION_DRIFT",
			Message:  "the schema version changed after the snapshot was captured; data is validated against the current schema",
		})
	}

	for _, tup := range data.GetTuples() {
		entityDef := current.GetEntityDefinitions()[tup.GetEntity().GetType()]
		if entityDef == nil {
			appendIssue(report, &base.SnapshotCompatibilityIssue{
				Severity:    SeverityError,
				Code:        "ENTITY_TYPE_NOT_DEFINED",
				Message:     "entity type " + tup.GetEntity().GetType() + " is not defined in the current schema",
				EntityType:  tup.GetEntity().GetType(),
				EntityId:    tup.GetEntity().GetId(),
				Relation:    tup.GetRelation(),
				SubjectType: tup.GetSubject().GetType(),
				SubjectId:   tup.GetSubject().GetId(),
			})
			continue
		}
		if err := validation.ValidateTuple(entityDef, tup); err != nil {
			appendIssue(report, issueFromError(err, tup.GetEntity().GetType(), tup.GetEntity().GetId(), tup.GetRelation(), tup.GetSubject().GetType(), tup.GetSubject().GetId()))
		}
	}

	for _, attr := range data.GetAttributes() {
		entityDef := current.GetEntityDefinitions()[attr.GetEntity().GetType()]
		if entityDef == nil {
			appendIssue(report, &base.SnapshotCompatibilityIssue{
				Severity:   SeverityError,
				Code:       "ENTITY_TYPE_NOT_DEFINED",
				Message:    "entity type " + attr.GetEntity().GetType() + " is not defined in the current schema",
				EntityType: attr.GetEntity().GetType(),
				EntityId:   attr.GetEntity().GetId(),
				Relation:   attr.GetAttribute(),
			})
			continue
		}
		if err := validation.ValidateAttribute(entityDef, attr); err != nil {
			appendIssue(report, issueFromError(err, attr.GetEntity().GetType(), attr.GetEntity().GetId(), attr.GetAttribute(), "", ""))
		}
	}

	for _, issue := range report.GetIssues() {
		if issue.GetSeverity() == SeverityError {
			report.Compatible = false
			break
		}
	}

	return report
}

// appendIssue appends an issue while bounding the detailed report size.
func appendIssue(report *base.RollbackCompatibilityReport, issue *base.SnapshotCompatibilityIssue) {
	if len(report.GetIssues()) >= maxIssuesPerReport {
		return
	}
	report.Issues = append(report.Issues, issue)
}

// issueFromError converts a validation error (often an ErrorCode name) into a
// structured compatibility issue.
func issueFromError(err error, entityType, entityID, relation, subjectType, subjectID string) *base.SnapshotCompatibilityIssue {
	code := "COMPATIBILITY_VALIDATION_FAILED"
	message := err.Error()
	if _, ok := base.ErrorCode_value[message]; ok {
		code = message
	} else if idx := strings.IndexByte(message, ':'); idx > 0 {
		// Some helpers wrap ErrorCode errors with context; keep the full text.
		_ = idx
	}
	return &base.SnapshotCompatibilityIssue{
		Severity:    SeverityError,
		Code:        code,
		Message:     message,
		EntityType:  entityType,
		EntityId:    entityID,
		Relation:    relation,
		SubjectType: subjectType,
		SubjectId:   subjectID,
	}
}
