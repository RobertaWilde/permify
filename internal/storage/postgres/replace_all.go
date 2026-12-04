package postgres

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Permify/permify/internal"
	"github.com/Permify/permify/internal/storage/postgres/snapshot"
	"github.com/Permify/permify/internal/storage/postgres/utils"
	"github.com/Permify/permify/pkg/database"
	db "github.com/Permify/permify/pkg/database/postgres"
	base "github.com/Permify/permify/pkg/pb/base/v1"
	"github.com/Permify/permify/pkg/token"
)

// ReplaceAll atomically expires every active tuple and attribute of the
// tenant and inserts the supplied collections as the new current state. It is
// the restore primitive used by point-in-time snapshot rollback.
func (w *DataWriter) ReplaceAll(
	ctx context.Context,
	tenantID string,
	tupleCollection *database.TupleCollection,
	attributeCollection *database.AttributeCollection,
) (token.EncodedSnapToken, error) {
	ctx, span := internal.Tracer.Start(ctx, "data-writer.replace-all")
	defer span.End()

	slog.DebugContext(ctx, "replacing all data for tenant_id", slog.String("tenant_id", tenantID))

	for i := 0; i <= w.database.GetMaxRetries(); i++ {
		tkn, err := w.replaceAll(ctx, tenantID, tupleCollection, attributeCollection)
		if err != nil {
			if utils.IsSerializationRelatedError(err) || pgconn.SafeToRetry(err) {
				slog.WarnContext(ctx, "serialization error during replace-all", slog.Int("retry", i))
				utils.WaitWithBackoff(ctx, tenantID, i)
				continue
			}
			return nil, utils.HandleError(ctx, span, err, base.ErrorCode_ERROR_CODE_DATASTORE)
		}
		return tkn, nil
	}

	return nil, errors.New(base.ErrorCode_ERROR_CODE_ERROR_MAX_RETRIES.String())
}

func (w *DataWriter) replaceAll(
	ctx context.Context,
	tenantID string,
	tupleCollection *database.TupleCollection,
	attributeCollection *database.AttributeCollection,
) (token.EncodedSnapToken, error) {
	tx, err := w.database.WritePool.BeginTx(ctx, w.txOptions)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	// Register a new transaction and obtain its xid and snapshot.
	var xid db.XID8
	var snapshotValue string
	if err = tx.QueryRow(ctx, utils.TransactionTemplate, tenantID).Scan(&xid, &snapshotValue); err != nil {
		return nil, err
	}

	// Expire all currently active records of the tenant.
	activeTxnID := int64(utils.ActiveRecordTxnID)
	if _, err = tx.Exec(ctx,
		`UPDATE relation_tuples SET expired_tx_id = $1 WHERE tenant_id = $2 AND expired_tx_id = $3::xid8`,
		xid, tenantID, activeTxnID,
	); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx,
		`UPDATE attributes SET expired_tx_id = $1 WHERE tenant_id = $2 AND expired_tx_id = $3::xid8`,
		xid, tenantID, activeTxnID,
	); err != nil {
		return nil, err
	}

	batch := &pgx.Batch{}
	if len(tupleCollection.GetTuples()) > 0 {
		if err = w.batchInsertRelationships(batch, xid, tenantID, tupleCollection); err != nil {
			return nil, err
		}
	}
	if len(attributeCollection.GetAttributes()) > 0 {
		if err = w.batchInsertAttributes(batch, xid, tenantID, attributeCollection); err != nil {
			return nil, err
		}
	}

	batchResult := tx.SendBatch(ctx, batch)
	for i := 0; i < batch.Len(); i++ {
		if _, err = batchResult.Exec(); err != nil {
			_ = batchResult.Close()
			return nil, err
		}
	}
	if err = batchResult.Close(); err != nil {
		return nil, err
	}

	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}

	return snapshot.NewToken(xid, snapshotValue).Encode(), nil
}
