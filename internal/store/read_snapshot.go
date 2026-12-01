package store

import (
	"context"
	"database/sql"
	"errors"
	"sync"
)

// ErrWriteInReadSnapshot is returned by every repository and Store method that
// writes -- or opens a transaction of its own -- when its context carries a
// read snapshot. A snapshot holds its request's one connection, so a write
// cannot run on it (the transaction is read-only) and must not take a second
// connection from the pool: with every connection held by a request waiting
// for another, the pool would deadlock. Writes belong outside the snapshot.
var ErrWriteInReadSnapshot = errors.New("store: write attempted inside a read snapshot")

// readSnapshot is one request's read-only REPEATABLE READ transaction.
type readSnapshot struct {
	db   *sql.DB
	tx   *txReader
	once sync.Once
}

type readSnapshotKey struct{}

func snapshotOf(ctx context.Context) *readSnapshot {
	snap, _ := ctx.Value(readSnapshotKey{}).(*readSnapshot)
	return snap
}

// inReadSnapshot refuses a write made with a snapshot context.
func inReadSnapshot(ctx context.Context) error {
	if snapshotOf(ctx) != nil {
		return ErrWriteInReadSnapshot
	}
	return nil
}

// ReadSnapshot opens one read-only REPEATABLE READ transaction (BEGIN
// ISOLATION LEVEL REPEATABLE READ READ ONLY) and returns a context carrying
// it, with the function that ends it. Every repository read made with the
// returned context runs on that transaction, so all of them see the database
// as of the transaction's first statement (PostgreSQL 13.2.2): an access
// decision and the data it admits are read from the same state, whatever a
// concurrent MOVE, ACL change or body rewrite commits meanwhile.
//
// The transaction holds one pool connection until release, which is
// idempotent; it also ends when ctx is cancelled. A caller releases it as soon
// as its reads are done, not when its work is: the DAV server reads a
// request's body before opening it and ends it at the first byte of the
// response, so client I/O never holds a connection. A read made with the
// context after release fails with sql.ErrTxDone. A context that already
// carries a snapshot is returned unchanged with a release that does nothing,
// so nested callers share the outer transaction. A Store without a database
// (tests' repository fakes) returns ctx unchanged.
//
// While the snapshot is open, write methods fail with ErrWriteInReadSnapshot
// instead of taking a second connection.
func (s *Store) ReadSnapshot(ctx context.Context) (context.Context, func(), error) {
	noop := func() {}
	if s == nil || snapshotOf(ctx) != nil {
		return ctx, noop, nil
	}
	db, ok := s.pool.(*sql.DB)
	if !ok || db == nil {
		return ctx, noop, nil
	}
	defer observeDB(ctx, "db.read_snapshot")()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		queryLogger.Error("db.read_snapshot", "could not start read snapshot: %v", err)
		return ctx, noop, err
	}
	snap := &readSnapshot{db: db, tx: newTxReader(tx)}
	release := func() {
		// The transaction wrote nothing, so rolling it back ends it as a
		// commit would and returns its connection to the pool. database/sql
		// holds the rollback until rows still open on it are closed.
		snap.once.Do(func() { _ = tx.Rollback() })
	}
	return context.WithValue(ctx, readSnapshotKey{}, snap), release, nil
}

// querier is what a read runs on: the pool, or a read-only transaction.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*dbRows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *dbRow
}

// dbRows is a statement's result rows. Close, which every reader defers,
// also hands the connection the rows were read on to the next statement.
type dbRows struct {
	*sql.Rows
	done func()
	once sync.Once
}

func (r *dbRows) Close() error {
	err := r.Rows.Close()
	if r.done != nil {
		r.once.Do(r.done)
	}
	return err
}

// dbRow is QueryRowContext's single row, read by its Scan as *sql.Row's is:
// sql.ErrNoRows when the statement returned none.
type dbRow struct {
	scan func(dest ...any) error
}

func (r *dbRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

// txReader runs reads on one read-only transaction, one statement at a time.
// A transaction is one connection, and lib/pq refuses a statement on a
// connection whose previous result rows are still open, so two goroutines
// reading through one snapshot context take turns: each statement waits for
// the rows before it to be closed, or for its context to end. A reader must
// therefore close its rows before it issues another statement on the same
// transaction; no repository nests a read inside a rows loop.
type txReader struct {
	tx   *sql.Tx
	turn chan struct{}
}

func newTxReader(tx *sql.Tx) *txReader {
	return &txReader{tx: tx, turn: make(chan struct{}, 1)}
}

func (t *txReader) QueryContext(ctx context.Context, query string, args ...any) (*dbRows, error) {
	select {
	case t.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	rows, err := t.tx.QueryContext(ctx, query, args...)
	if err != nil {
		<-t.turn
		return nil, err
	}
	return &dbRows{Rows: rows, done: func() { <-t.turn }}, nil
}

func (t *txReader) QueryRowContext(ctx context.Context, query string, args ...any) *dbRow {
	return &dbRow{scan: func(dest ...any) error {
		rows, err := t.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return err
			}
			return sql.ErrNoRows
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		return rows.Close()
	}}
}

// dbPool is the connection pool a repository runs on, routed by the context
// of each call: a read runs on the context's read snapshot when it carries one
// opened on this pool, and on the pool otherwise; a write -- ExecContext or
// BeginTx -- is refused with ErrWriteInReadSnapshot inside a snapshot. A write
// issued through QueryRowContext (INSERT/UPDATE ... RETURNING) checks
// inReadSnapshot itself before it is made.
type dbPool struct {
	db *sql.DB
}

// snapshot is the read snapshot ctx carries on this pool, if any.
func (p dbPool) snapshot(ctx context.Context) *txReader {
	if snap := snapshotOf(ctx); snap != nil && snap.db == p.db {
		return snap.tx
	}
	return nil
}

func (p dbPool) QueryContext(ctx context.Context, query string, args ...any) (*dbRows, error) {
	if tx := p.snapshot(ctx); tx != nil {
		return tx.QueryContext(ctx, query, args...)
	}
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return &dbRows{Rows: rows}, nil
}

func (p dbPool) QueryRowContext(ctx context.Context, query string, args ...any) *dbRow {
	if tx := p.snapshot(ctx); tx != nil {
		return tx.QueryRowContext(ctx, query, args...)
	}
	return &dbRow{scan: p.db.QueryRowContext(ctx, query, args...).Scan}
}

func (p dbPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	return p.db.ExecContext(ctx, query, args...)
}

func (p dbPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	return p.db.BeginTx(ctx, opts)
}

// readConsistent runs read over one read-only REPEATABLE READ transaction:
// the context's read snapshot when it carries one opened on db, which is
// already such a transaction, or a new one on db otherwise.
func readConsistent(ctx context.Context, db *sql.DB, read func(querier) error) error {
	if tx := (dbPool{db: db}).snapshot(ctx); tx != nil {
		return read(tx)
	}
	if err := inReadSnapshot(ctx); err != nil {
		// A snapshot on another database: a transaction here would take a
		// second connection while the request holds one.
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := read(newTxReader(tx)); err != nil {
		return err
	}
	return tx.Commit()
}
