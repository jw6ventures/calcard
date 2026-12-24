package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
)

// ErrNotFound indicates a missing or unauthorized resource lookup.
var ErrNotFound = errors.New("record not found")

// ErrLockConflict indicates that a conflicting lock prevents the operation.
var ErrLockConflict = errors.New("lock conflict")

// ErrLockLimit indicates that a new lock would exceed the number of active
// locks one resource or one user may have.
var ErrLockLimit = errors.New("lock limit reached")

// ErrLockTokenWithdrawn means a lock token the request's If header held
// through no longer names an active lock on the resource it was matched
// against, or that resource no longer has the entity tag or sync token the
// header matched (LockPrecondition.StatePin): an UNLOCK, a move of the lock,
// or a write to the resource came between the header's evaluation and the
// write. The write changed nothing, and the request must evaluate its If
// header again against the state as it now stands. It is a state change, so
// a caller retrying on ErrResourceStateChanged retries on it.
var ErrLockTokenWithdrawn = fmt.Errorf("%w: lock token withdrawn", ErrResourceStateChanged)

// ErrConflict indicates the requested change conflicts with an existing record.
var ErrConflict = errors.New("record conflict")

// ErrAtomicStateUnsupported means a repository configuration cannot make a
// collection and its DAV state visible as one indivisible operation.
var ErrAtomicStateUnsupported = errors.New("atomic DAV state operation unsupported")

// isConnError reports whether err indicates a database connectivity problem
// (the server is unreachable, the connection was dropped, or the pool is
// closed) as opposed to an ordinary query-level failure such as a constraint
// violation. It deliberately ignores context cancellation/deadline errors,
// which describe the caller giving up rather than the database being down.
func isConnError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) || errors.Is(err, io.EOF) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}
