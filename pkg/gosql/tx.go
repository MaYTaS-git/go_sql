package gosql

import (
	"context"
	"fmt"

	"gosql/internal/config"
	"gosql/internal/pgwire"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// Tx represents an explicit ACID MVCC transaction on an embedded DB handle.
type Tx struct {
	db     *DB
	sess   *pgwire.Session
	closed bool
}

// Begin starts an explicit read-write MVCC transaction tied to this Tx handle.
func (db *DB) Begin(ctx context.Context) (*Tx, error) {
	_ = ctx
	txn := storage.NewTxn(db.engine, db.clock, false)
	txn.SetExplicit(true)
	return &Tx{
		db: db,
		sess: &pgwire.Session{
			User:      "postgres",
			Database:  "postgres",
			Catalog:   db.cat,
			Engine:    db.engine,
			Clock:     db.clock,
			Config:    config.DefaultConfig(),
			ActiveTxn: txn,
			InTxn:     true,
		},
	}, nil
}

// Exec executes a SQL DDL/DML statement inside the transaction.
func (tx *Tx) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	_ = ctx
	if tx.closed {
		return 0, fmt.Errorf("transaction has already been closed")
	}
	stmt, err := tx.db.parseCached(query)
	if err != nil {
		return 0, err
	}
	if len(args) > 0 {
		stmt, err = planner.BindStatementParams(stmt, args)
		if err != nil {
			return 0, err
		}
	}
	var discard discardWriter
	if err := pgwire.ExecuteBoundStmt(&discard, stmt, tx.sess); err != nil {
		return 0, err
	}
	return discard.lastCount, nil
}

// Commit commits the active MVCC transaction and releases its state.
func (tx *Tx) Commit(ctx context.Context) error {
	_ = ctx
	if tx.closed {
		return fmt.Errorf("transaction has already been closed")
	}
	tx.closed = true
	if tx.sess.ActiveTxn == nil {
		return nil
	}
	if tx.sess.InError {
		_ = tx.sess.ActiveTxn.Rollback()
		tx.sess.ActiveTxn = nil
		return fmt.Errorf("current transaction is aborted")
	}
	err := tx.sess.ActiveTxn.Commit()
	tx.sess.ActiveTxn = nil
	tx.sess.InTxn = false
	return err
}

// Rollback aborts the active MVCC transaction cleanly.
func (tx *Tx) Rollback(ctx context.Context) error {
	_ = ctx
	if tx.closed {
		return nil
	}
	tx.closed = true
	if tx.sess.ActiveTxn != nil {
		err := tx.sess.ActiveTxn.Rollback()
		tx.sess.ActiveTxn = nil
		tx.sess.InTxn = false
		return err
	}
	return nil
}
