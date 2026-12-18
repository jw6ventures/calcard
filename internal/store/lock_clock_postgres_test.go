package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
)

// newShortPostgresLock creates a one-second exclusive lock of a new user's at
// path, made from the collection path newPostgresCalendar returns, and hands
// back the pool, the store, and the path.
func newShortPostgresLock(t *testing.T, token string, path func(collection string) string) (*sql.DB, *Store, string) {
	t.Helper()
	pool := newPostgresPool(t)
	s := New(pool)
	userID, calendarID := newPostgresCalendar(t, s, "lockclock")
	collection := fmt.Sprintf("/dav/calendars/%d", calendarID)
	if _, err := s.Locks.Create(context.Background(), Lock{
		Token: token, ResourcePath: path(collection), UserID: userID,
		LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 1,
	}); err != nil {
		t.Fatalf("create lock: %v", err)
	}
	return pool, s, collection
}

// waitForPostgresLockExpiry waits, by the database's clock, for the lock
// token names to expire.
func waitForPostgresLockExpiry(t *testing.T, pool *sql.DB, token string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var expired bool
		if err := pool.QueryRowContext(context.Background(), `SELECT NOT EXISTS (SELECT 1 FROM locks WHERE token = $1 AND expires_at > clock_timestamp())`, token).Scan(&expired); err != nil {
			t.Fatalf("poll expiry: %v", err)
		}
		if expired {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the lock did not expire")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A write's transaction reads the locks that bind it once it holds its path
// locks, possibly long after it began. It judges their expiry as LOCK does
// (clock_timestamp(), when it reads them), not at NOW(), the transaction's
// start: a lock that expired while the write waited is gone for it, as it is
// for a LOCK granted meanwhile.
func TestActiveLocksForPreconditionsTxJudgesExpiryWhenRead(t *testing.T) {
	const token = "opaquelocktoken:short"
	pool, s, collection := newShortPostgresLock(t, token, func(collection string) string { return collection + "/event" })
	ctx := context.Background()
	preconditions := []LockPrecondition{NewLockPrecondition(collection + "/event")}

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	locks, err := activeLocksForPreconditionsTx(ctx, tx, preconditions)
	if err != nil {
		t.Fatalf("read locks: %v", err)
	}
	if len(locks) != 1 {
		t.Fatalf("read %d locks before expiry, want 1", len(locks))
	}

	waitForPostgresLockExpiry(t, pool, token)

	locks, err = activeLocksForPreconditionsTx(ctx, tx, preconditions)
	if err != nil {
		t.Fatalf("read locks: %v", err)
	}
	if len(locks) != 0 {
		t.Fatalf("read %d locks after expiry, want none: expiry was judged at the transaction's start", len(locks))
	}
}

// A collection DELETE, MOVE or COPY checks the locks below the collection, and
// a MOVE carries them along, inside its path-locked transaction. Both judge
// expiry when they run: a member's lock that expired while the transaction
// waited neither refuses it nor moves with the collection.
func TestCollectionLocksBelowJudgeExpiryWhenRead(t *testing.T) {
	const token = "opaquelocktoken:short-member"
	pool, s, collection := newShortPostgresLock(t, token, func(collection string) string { return collection + "/member" })
	ctx := context.Background()

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	if err := validateLocksBelowTx(ctx, tx, []string{collection}, nil); !errors.Is(err, ErrLockConflict) {
		t.Fatalf("validateLocksBelowTx() before expiry = %v, want ErrLockConflict", err)
	}

	waitForPostgresLockExpiry(t, pool, token)

	if err := validateLocksBelowTx(ctx, tx, []string{collection}, nil); err != nil {
		t.Fatalf("validateLocksBelowTx() after expiry = %v, want nil: expiry was judged at the transaction's start", err)
	}
	if err := moveLockTreeTx(ctx, tx, collection, collection+"0"); err != nil {
		t.Fatalf("moveLockTreeTx: %v", err)
	}
	var resourcePath string
	if err := tx.QueryRowContext(ctx, `SELECT resource_path FROM locks WHERE token = $1`, token).Scan(&resourcePath); err != nil {
		t.Fatalf("read lock: %v", err)
	}
	if resourcePath != collection+"/member" {
		t.Fatalf("expired lock moved to %s, want it left at %s/member", resourcePath, collection)
	}
}
