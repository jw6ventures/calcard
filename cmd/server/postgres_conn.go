package main

import (
	"context"
	"database/sql/driver"
	"fmt"
)

// lib/pq retires a connection before it cancels a statement run directly on
// it, so the cutoff that CancelRequest starts can run out whatever becomes of
// the statement. It keeps the connection when it cancels a prepared statement,
// so there the cutoff has to be called off once the statement is finished. The
// wrappers here exist to see that.

// libpqConn, libpqStmt and libpqRows are the driver interfaces lib/pq's types
// implement, all of which database/sql must still find on the wrappers.
type libpqConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.NamedValueChecker
	driver.Pinger
	driver.QueryerContext
	driver.SessionResetter
	driver.Validator
}

type libpqStmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
}

type libpqRows interface {
	driver.RowsNextResultSet
	driver.RowsColumnTypeDatabaseTypeName
	driver.RowsColumnTypeLength
	driver.RowsColumnTypePrecisionScale
	driver.RowsColumnTypeScanType
}

type postgresConn struct {
	libpqConn
	socket *interruptibleConn
}

func newPostgresConn(conn driver.Conn, socket *interruptibleConn) (*postgresConn, error) {
	pqConn, ok := conn.(libpqConn)
	if !ok {
		return nil, fmt.Errorf("lib/pq connection %T lacks an expected driver interface", conn)
	}
	return &postgresConn{libpqConn: pqConn, socket: socket}, nil
}

// IsValid also reports a cut lib/pq has not run into, which happens when the
// statement finished but its CancelRequest outlasted the grace.
func (c *postgresConn) IsValid() bool {
	return !c.socket.isInterrupted() && c.libpqConn.IsValid()
}

func (c *postgresConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	stmt, err := c.libpqConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	pqStmt, ok := stmt.(libpqStmt)
	if !ok {
		// A COPY statement takes no context, so nothing cancels it.
		return stmt, nil
	}
	return &postgresStmt{libpqStmt: pqStmt, socket: c.socket}, nil
}

// postgresStmt calls off the cutoff when an execution finishes. lib/pq does
// not finish one while its CancelRequest is being sent, so the cutoff cannot
// start afterwards.
type postgresStmt struct {
	libpqStmt
	socket *interruptibleConn
}

func (s *postgresStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	defer s.socket.keep()
	return s.libpqStmt.ExecContext(ctx, args)
}

func (s *postgresStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := s.libpqStmt.QueryContext(ctx, args)
	if err != nil {
		s.socket.keep()
		return nil, err
	}
	pqRows, ok := rows.(libpqRows)
	if !ok {
		_ = rows.Close()
		s.socket.keep()
		return nil, fmt.Errorf("lib/pq rows %T lack an expected driver interface", rows)
	}
	return &postgresRows{libpqRows: pqRows, socket: s.socket}, nil
}

// postgresRows is the result of a prepared query, which is finished only once
// its rows are closed.
type postgresRows struct {
	libpqRows
	socket *interruptibleConn
}

func (r *postgresRows) Close() error {
	defer r.socket.keep()
	return r.libpqRows.Close()
}
