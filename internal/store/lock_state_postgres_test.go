package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lib/pq"
)

// lockStateFixture is a schema with a user and a calendar, reached through a
// Store whose sessions use the server's default isolation and one whose
// sessions default to REPEATABLE READ, as a server configured so would.
type lockStateFixture struct {
	t        *testing.T
	baseDB   *sql.DB
	base     *Store
	rrDB     *sql.DB
	rr       *Store
	schema   string
	userID   int64
	calendar int64
}

func newLockStateFixture(t *testing.T) *lockStateFixture {
	t.Helper()
	baseDB := newPostgresPool(t)
	ctx := context.Background()
	var schema string
	if err := baseDB.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	rrDB, err := sql.Open("postgres", withSessionDefault(t, withSearchPath(t, postgresDSN(t), schema), "default_transaction_isolation", "repeatable read"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rrDB.Close() })
	var isolation string
	if err := rrDB.QueryRowContext(ctx, `SHOW default_transaction_isolation`).Scan(&isolation); err != nil || isolation != "repeatable read" {
		t.Fatalf("session default isolation = %q, %v; want repeatable read", isolation, err)
	}
	f := &lockStateFixture{t: t, baseDB: baseDB, base: New(baseDB), rrDB: rrDB, rr: New(rrDB), schema: schema}
	f.userID, f.calendar = newPostgresCalendar(t, f.base, "locks")
	return f
}

// store is the Store over the session default named by isolation.
func (f *lockStateFixture) store(isolation string) (*Store, *sql.DB) {
	if isolation == "repeatable read" {
		return f.rr, f.rrDB
	}
	return f.base, f.baseDB
}

func (f *lockStateFixture) path(member string) string {
	return MemberStatePath(calendarCollectionLockPath(f.calendar), member)
}

// lock creates an hour-long exclusive lock of the fixture's user on
// resourcePath and returns its token.
func (f *lockStateFixture) lock(resourcePath string) string {
	f.t.Helper()
	token := fmt.Sprintf("opaquelocktoken:%s-%d", f.schema, time.Now().UnixNano())
	if _, err := f.base.Locks.Create(context.Background(), Lock{
		Token: token, ResourcePath: resourcePath, UserID: f.userID, LockScope: "exclusive", LockType: "write",
		Depth: "0", TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		f.t.Fatal(err)
	}
	return token
}

// hold begins a transaction of pool's holding the DAV path locks of paths, as
// a concurrent writer of them does, and returns it with its backend PID.
func (f *lockStateFixture) hold(pool *sql.DB, paths ...string) (*sql.Tx, int) {
	f.t.Helper()
	ctx := context.Background()
	holder, err := pool.BeginTx(ctx, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { holder.Rollback() })
	if err := acquireDAVPathLocks(ctx, holder, paths...); err != nil {
		f.t.Fatal(err)
	}
	var pid int
	if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		f.t.Fatal(err)
	}
	return holder, pid
}

func (f *lockStateFixture) exec(tx *sql.Tx, query string, args ...any) {
	f.t.Helper()
	if _, err := tx.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatal(err)
	}
}

// whileHeld runs op once it waits on holder, commits holder, and returns
// what op returned.
func (f *lockStateFixture) whileHeld(holder *sql.Tx, holderPID int, beforeCommit func(), op func() error) error {
	f.t.Helper()
	done := make(chan error, 1)
	go func() { done <- op() }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var blocked int
		if err := f.baseDB.QueryRowContext(context.Background(), `
SELECT COUNT(*) FROM pg_stat_activity
WHERE application_name = $1 AND $2 = ANY(pg_blocking_pids(pid))`, f.schema, holderPID).Scan(&blocked); err != nil {
			f.t.Fatal(err)
		}
		if blocked == 1 {
			break
		}
		select {
		case err := <-done:
			f.t.Fatalf("operation finished without waiting on the holder: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			f.t.Fatal("operation never waited on the holder")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if beforeCommit != nil {
		beforeCommit()
	}
	if err := holder.Commit(); err != nil {
		f.t.Fatal(err)
	}
	return <-done
}

func (f *lockStateFixture) lockExists(token string) bool {
	f.t.Helper()
	var exists bool
	if err := f.baseDB.QueryRowContext(context.Background(), `SELECT EXISTS (SELECT 1 FROM locks WHERE token=$1)`, token).Scan(&exists); err != nil {
		f.t.Fatal(err)
	}
	return exists
}

// Every transaction that relies on the locks it reads once it holds their
// paths reads them under READ COMMITTED, whatever the session default. An
// UNLOCK that withdraws a lock token while the write waits for its path
// commits before the write reads the locks; under a REPEATABLE READ default
// the write's snapshot, taken by its first statement ahead of the wait, would
// still hold the token and let the write commit.
func TestPostgres_LockedWritesSeeATokenWithdrawnWhileTheyWaitUnderRepeatableReadDefault(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		op      func(f *lockStateFixture, requirement []LockPrecondition, other string) error
		changed func(f *lockStateFixture, other string) bool
	}{
		{
			name: "ACL",
			op: func(f *lockStateFixture, requirement []LockPrecondition, _ string) error {
				return f.rr.SetACLAndState(ctx, f.path("acl"), []ACLEntry{{PrincipalHref: "/dav/principals/2", IsGrant: true, Privilege: "read"}}, ACLResourceExpectation{}, requirement)
			},
			changed: func(f *lockStateFixture, _ string) bool {
				entries, err := f.base.ACLEntries.ListByResource(ctx, f.path("acl"))
				if err != nil {
					t.Fatal(err)
				}
				return len(entries) != 0
			},
		},
		{
			name: "LOCK",
			op: func(f *lockStateFixture, requirement []LockPrecondition, _ string) error {
				_, err := f.rr.CreateLockAndState(ctx, Lock{
					Token: "opaquelocktoken:created-" + f.schema, ResourcePath: f.path("created"), UserID: f.userID,
					LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 60, ExpiresAt: time.Now().Add(time.Hour),
				}, nil, requirement)
				return err
			},
			changed: func(f *lockStateFixture, _ string) bool { return f.lockExists("opaquelocktoken:created-" + f.schema) },
		},
		{
			name: "UNLOCK",
			op: func(f *lockStateFixture, requirement []LockPrecondition, other string) error {
				return f.rr.DeleteLockAndState(ctx, other, f.path("other"), requirement)
			},
			changed: func(f *lockStateFixture, other string) bool { return !f.lockExists(other) },
		},
		{
			name: "LOCK refresh",
			op: func(f *lockStateFixture, requirement []LockPrecondition, other string) error {
				_, err := f.rr.RefreshLockAndState(ctx, other, f.path("other"), 600, requirement)
				return err
			},
			changed: func(f *lockStateFixture, other string) bool {
				lock, err := f.base.Locks.GetByToken(ctx, other)
				if err != nil {
					t.Fatal(err)
				}
				return lock.TimeoutSeconds == 600
			},
		},
		{
			name: "MKCOL",
			op: func(f *lockStateFixture, requirement []LockPrecondition, _ string) error {
				_, err := f.rr.CreateAddressBookAndState(ctx, AddressBook{UserID: f.userID, Name: "Created"}, requirement)
				return err
			},
			changed: func(f *lockStateFixture, _ string) bool {
				books, err := f.base.AddressBooks.ListByUser(ctx, f.userID)
				if err != nil {
					t.Fatal(err)
				}
				for _, book := range books {
					if book.Name == "Created" {
						return true
					}
				}
				return false
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			held := f.path("held")
			token := f.lock(held)
			other := f.lock(f.path("other"))
			requirement := []LockPrecondition{NewLockTokenRequirement(held, []string{token})}

			holder, pid := f.hold(f.baseDB, held)
			f.exec(holder, `DELETE FROM locks WHERE token=$1`, token)
			err := f.whileHeld(holder, pid, nil, func() error { return tc.op(f, requirement, other) })
			if !errors.Is(err, ErrLockTokenWithdrawn) {
				t.Fatalf("error = %v, want ErrLockTokenWithdrawn", err)
			}
			if tc.changed(f, other) {
				t.Fatal("the write committed under a withdrawn lock token")
			}
		})
	}
}

// A LOCK of an address book that did not exist when the request resolved it
// is taken on the book's pending path. A MKCOL that creates the book holds
// that path while it moves the pending locks to the book; a LOCK that waited
// behind it finds the book there once it holds the path, and is refused
// rather than recorded on a path no write to the book consults any more.
func TestPostgres_PendingAddressBookLockRefusedOnceTheBookAppears(t *testing.T) {
	ctx := context.Background()
	for _, isolation := range []string{"default", "repeatable read"} {
		t.Run(isolation, func(t *testing.T) {
			f := newLockStateFixture(t)
			s, _ := f.store(isolation)
			pending := pendingAddressBookLockPathPrefix(f.userID) + "Book"
			absent := false
			lock := Lock{
				Token: "opaquelocktoken:pending-" + f.schema, ResourcePath: pending, UserID: f.userID,
				LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 60, ExpiresAt: time.Now().Add(time.Hour),
				ExpectedTargetExists: &absent,
			}

			holder, pid := f.hold(f.baseDB, pending)
			f.exec(holder, createAddressBookQuery, f.userID, "Book", nil, nil, nil, nil)
			err := f.whileHeld(holder, pid, nil, func() error {
				_, err := s.CreateLockAndState(ctx, lock, nil, nil)
				return err
			})
			if !errors.Is(err, ErrResourceStateChanged) {
				t.Fatalf("error = %v, want ErrResourceStateChanged", err)
			}
			if f.lockExists(lock.Token) {
				t.Fatal("the lock was recorded on the pending path of a book that exists")
			}
		})
	}
}

// A LOCK refresh decides whether the lock is still active, and from when its
// new timeout runs, by the time it actually refreshes: once it holds the
// lock's path, not when its transaction began. A lock that expires while the
// refresh waits is not revived, and a lock refreshed after a wait keeps its
// whole timeout from the refresh on.
func TestPostgres_LockRefreshIsDecidedWhenItRefreshes(t *testing.T) {
	ctx := context.Background()
	t.Run("expired while waiting", func(t *testing.T) {
		f := newLockStateFixture(t)
		token := f.lock(f.path("x"))
		holder, pid := f.hold(f.baseDB, f.path("x"))
		err := f.whileHeld(holder, pid, func() {
			if _, err := f.baseDB.ExecContext(ctx, `UPDATE locks SET expires_at = clock_timestamp() - interval '1 millisecond' WHERE token=$1`, token); err != nil {
				t.Fatal(err)
			}
		}, func() error {
			_, err := f.base.RefreshLockAndState(ctx, token, f.path("x"), 600, nil)
			return err
		})
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
		var revived bool
		if err := f.baseDB.QueryRowContext(ctx, `SELECT expires_at > clock_timestamp() FROM locks WHERE token=$1`, token).Scan(&revived); err != nil {
			t.Fatal(err)
		}
		if revived {
			t.Fatal("the refresh revived a lock that expired while it waited")
		}
	})
	t.Run("timeout runs from the refresh", func(t *testing.T) {
		f := newLockStateFixture(t)
		token := f.lock(f.path("x"))
		holder, pid := f.hold(f.baseDB, f.path("x"))
		var released time.Time
		var refreshed *Lock
		err := f.whileHeld(holder, pid, func() {
			time.Sleep(1500 * time.Millisecond)
			if err := f.baseDB.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&released); err != nil {
				t.Fatal(err)
			}
		}, func() error {
			var err error
			refreshed, err = f.base.RefreshLockAndState(ctx, token, f.path("x"), 60, nil)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if want := released.Add(60 * time.Second); refreshed.ExpiresAt.Before(want) {
			t.Fatalf("refreshed lock expires at %v, before %v: its timeout ran from before the refresh", refreshed.ExpiresAt, want)
		}
	})
}

// UNLOCK removes a lock only while it is there: of two UNLOCKs of one lock
// that both found it, the one that finds it gone once it holds the lock's
// path reports it missing rather than succeeding without checking anything.
// The repository's own Delete stays idempotent.
func TestPostgres_UnlockOfALockRemovedWhileItWaitsReportsItMissing(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	token := f.lock(f.path("x"))
	holder, pid := f.hold(f.baseDB, f.path("x"))
	f.exec(holder, `DELETE FROM locks WHERE token=$1`, token)
	err := f.whileHeld(holder, pid, nil, func() error { return f.base.DeleteLockAndState(ctx, token, f.path("x"), nil) })
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteLockAndState() error = %v, want ErrNotFound", err)
	}
	if err := f.base.Locks.Delete(ctx, token); err != nil {
		t.Fatalf("Locks.Delete() of a missing lock = %v, want nil", err)
	}
}

// An If header list can hold through a resource's entity tag or a
// collection's sync token besides its lock tokens (RFC 4918 §10.4.4, RFC 6578
// §5), by matching it or by ruling an entity tag out with Not, and through the
// state the birthday calendar's are generated from. A write relying on it
// commits only while that state still holds: a change committed while the
// relying write waits for its paths fails it with ErrLockTokenWithdrawn, on
// which the request evaluates its If header again. That includes an entity
// tag ruled out and then restored, as writing the octets it is a digest of
// again does. A state left alone lets the write through.
func TestPostgres_WriteRelyingOnAResourceStateFailsOnceItChanges(t *testing.T) {
	ctx := context.Background()
	books := func(f *lockStateFixture, year int) ResourceStatePin {
		listed, err := f.base.AddressBooks.ListByUser(ctx, f.userID)
		if err != nil {
			t.Fatal(err)
		}
		state := &AddressBooksState{UserID: f.userID, Year: year}
		for _, book := range listed {
			state.Books = append(state.Books, AddressBookVersion{ID: book.ID, CTag: book.CTag, UpdatedAt: book.UpdatedAt})
		}
		return ResourceStatePin{AddressBooks: state}
	}
	thisYear := time.Now().UTC().Year()
	birthdayPath := func(book int64) string { return fmt.Sprintf("/dav/calendars/-1/birthday-%d-alice@calcard", book) }
	for _, tc := range []struct {
		name string
		// pinned is the pinned path and its state, given the fixture's
		// address book.
		pinned func(f *lockStateFixture, book int64) (string, ResourceStatePin)
		// held is the path the concurrent writer holds, and change what it
		// writes there, nothing when empty.
		held   func(f *lockStateFixture, book int64) string
		change string
		// stale reports that the pinned state no longer holds without any
		// change.
		stale bool
	}{
		{
			name: "member entity tag",
			pinned: func(f *lockStateFixture, _ int64) (string, ResourceStatePin) {
				return f.path("b"), ResourceStatePin{ETag: "etag-b"}
			},
			change: `UPDATE events SET etag='etag-b2' WHERE resource_name='b'`,
		},
		{
			name: "collection sync token",
			pinned: func(f *lockStateFixture, _ int64) (string, ResourceStatePin) {
				cal, err := f.base.Calendars.GetByID(ctx, f.calendar)
				if err != nil {
					t.Fatal(err)
				}
				return calendarCollectionLockPath(f.calendar), ResourceStatePin{UpdatedAt: cal.UpdatedAt}
			},
			change: `UPDATE events SET etag='etag-b2' WHERE resource_name='b'`,
		},
		{
			name: "member entity tag unchanged",
			pinned: func(f *lockStateFixture, _ int64) (string, ResourceStatePin) {
				return f.path("b"), ResourceStatePin{ETag: "etag-b"}
			},
		},
		{
			name: "member entity tag ruled out and restored",
			pinned: func(f *lockStateFixture, _ int64) (string, ResourceStatePin) {
				return f.path("b"), ResourceStatePin{NotETags: []string{"etag-b0"}}
			},
			change: `UPDATE events SET etag='etag-b0' WHERE resource_name='b'`,
		},
		{
			name: "member entity tag ruled out and kept out",
			pinned: func(f *lockStateFixture, _ int64) (string, ResourceStatePin) {
				return f.path("b"), ResourceStatePin{NotETags: []string{"etag-b0"}}
			},
		},
		{
			name: "missing member entity tag ruled out",
			pinned: func(f *lockStateFixture, _ int64) (string, ResourceStatePin) {
				return f.path("missing"), ResourceStatePin{NotETags: []string{"etag-missing"}}
			},
		},
		{
			name: "birthday source contact changed",
			pinned: func(f *lockStateFixture, book int64) (string, ResourceStatePin) {
				return birthdayPath(book), books(f, thisYear)
			},
			held: func(_ *lockStateFixture, book int64) string {
				return addressBookCollectionLockPath(book)
			},
			change: `UPDATE address_books SET ctag=ctag+1, updated_at=NOW()`,
		},
		{
			name: "birthday source address book created",
			pinned: func(f *lockStateFixture, book int64) (string, ResourceStatePin) {
				return birthdayPath(book), books(f, thisYear)
			},
			held: func(f *lockStateFixture, _ int64) string {
				return pendingAddressBookLockPathPrefix(f.userID) + "new"
			},
			change: `INSERT INTO address_books (user_id, name) SELECT user_id, 'new' FROM address_books LIMIT 1`,
		},
		{
			name: "birthday source unchanged",
			pinned: func(f *lockStateFixture, book int64) (string, ResourceStatePin) {
				return birthdayPath(book), books(f, thisYear)
			},
			held: func(_ *lockStateFixture, book int64) string {
				return addressBookCollectionLockPath(book)
			},
		},
		{
			// The birthday calendar is generated for the current year, so
			// one generated before the year turned is no longer its state.
			name: "birthday generation year passed",
			pinned: func(f *lockStateFixture, book int64) (string, ResourceStatePin) {
				return birthdayPath(book), books(f, thisYear-1)
			},
			held: func(_ *lockStateFixture, book int64) string {
				return addressBookCollectionLockPath(book)
			},
			stale: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			for _, name := range []string{"a", "b"} {
				if _, err := f.base.Events.Upsert(ctx, Event{CalendarID: f.calendar, UID: name, ResourceName: name, RawICAL: postgresCalendarObject(name, name), ETag: "etag-" + name}); err != nil {
					t.Fatal(err)
				}
			}
			book, err := f.base.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: "people"})
			if err != nil {
				t.Fatal(err)
			}
			pinnedPath, pin := tc.pinned(f, book.ID)
			requirement := []LockPrecondition{{ResourcePath: pinnedPath, ReadOnly: true, StatePin: &pin}}

			heldPath := f.path("b")
			if tc.held != nil {
				heldPath = tc.held(f, book.ID)
			}
			holder, pid := f.hold(f.baseDB, heldPath)
			if tc.change != "" {
				f.exec(holder, tc.change)
			}
			err = f.whileHeld(holder, pid, nil, func() error {
				return f.rr.SetACLAndState(ctx, f.path("a"), []ACLEntry{{PrincipalHref: "/dav/principals/2", IsGrant: true, Privilege: "read"}}, ACLResourceExpectation{}, requirement)
			})
			entries, listErr := f.base.ACLEntries.ListByResource(ctx, f.path("a"))
			if listErr != nil {
				t.Fatal(listErr)
			}
			if tc.change == "" && !tc.stale {
				if err != nil || len(entries) == 0 {
					t.Fatalf("error = %v, %d entries; want the write to commit while the state holds", err, len(entries))
				}
				return
			}
			if !errors.Is(err, ErrLockTokenWithdrawn) || len(entries) != 0 {
				t.Fatalf("error = %v, %d entries; want ErrLockTokenWithdrawn and nothing written", err, len(entries))
			}
		})
	}
}

// An address book created outside DAV, through the repository the UI uses or
// as a user's default, changes the state the birthday calendar is generated
// from as a DAV MKCOL of one does, so it waits as that does for a write
// relying on that state, which holds the user's address books shared
// (addressBooksStatePaths) until it commits.
func TestPostgres_AddressBookCreationWaitsForAWriteRelyingOnTheBirthdaySource(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		create func(f *lockStateFixture) error
	}{
		{name: "repository", create: func(f *lockStateFixture) error {
			_, err := f.base.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: "created"})
			return err
		}},
		{name: "default", create: func(f *lockStateFixture) error {
			return f.base.ensureDefaultAddressBook(ctx, f.userID)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			holder, err := f.baseDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { holder.Rollback() })
			if err := acquireDAVPathLockSet(ctx, holder, nil, addressBooksStatePaths(AddressBooksState{UserID: f.userID})); err != nil {
				t.Fatal(err)
			}
			var pid int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			if err := f.whileHeld(holder, pid, nil, func() error { return tc.create(f) }); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// An address book's creation holds only its owner's pending path: one named
// so that a path built from its name would reach above it, as ".." does, or
// below it, as "a/b" does, waits no more than any other for a write of
// another user's relying on that user's address books.
func TestPostgres_AddressBookCreationLocksOnlyItsOwnersPendingPath(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"Work", "..", ".", "a/b"} {
		t.Run(name, func(t *testing.T) {
			f := newLockStateFixture(t)
			other, err := f.base.Users.UpsertOAuthUser(ctx, "subject-other", "other@example.test", "Other", "Other")
			if err != nil {
				t.Fatal(err)
			}
			holder, err := f.baseDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			if err := acquireDAVPathLockSet(ctx, holder, nil, addressBooksStatePaths(AddressBooksState{UserID: other.ID})); err != nil {
				t.Fatal(err)
			}
			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if _, err := f.base.AddressBooks.Create(bounded, AddressBook{UserID: f.userID, Name: name}); err != nil {
				t.Fatalf("Create(%q) while another user's address books are held = %v, want it created without waiting", name, err)
			}
		})
	}
}

// A user's default address book is created only when, once its creation
// holds the user's pending path, the user still has none: an address book a
// concurrent MKCOL created meanwhile, under the same name or another, is
// found rather than refused by the name's uniqueness.
func TestPostgres_DefaultAddressBookFindsOneCreatedWhileItWaits(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	holder, pid := f.hold(f.baseDB, pendingAddressBookLockPathPrefix(f.userID)+"Contacts")
	f.exec(holder, createAddressBookQuery, f.userID, "Contacts", nil, nil, nil, nil)
	if err := f.whileHeld(holder, pid, nil, func() error { return f.base.ensureDefaultAddressBook(ctx, f.userID) }); err != nil {
		t.Fatalf("ensureDefaultAddressBook() after a concurrent MKCOL of Contacts = %v, want nil", err)
	}
	books, err := f.base.AddressBooks.ListByUser(ctx, f.userID)
	if err != nil || len(books) != 1 {
		t.Fatalf("address books = %d, %v; want the one the MKCOL created", len(books), err)
	}
}

// A LOCK decides whether another lock conflicts with it, and from when its
// timeout runs, by the time it creates the lock: once it holds the paths, not
// when its transaction began. A conflicting lock that expires while the LOCK
// waits refuses nothing, and a lock created after a wait keeps its whole
// timeout from its creation on.
func TestPostgres_LockCreationIsDecidedWhenItCreates(t *testing.T) {
	ctx := context.Background()
	newLock := func(f *lockStateFixture) Lock {
		return Lock{
			Token: "opaquelocktoken:created-" + f.schema, ResourcePath: f.path("x"), UserID: f.userID,
			LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 60,
		}
	}
	t.Run("conflict expired while waiting", func(t *testing.T) {
		f := newLockStateFixture(t)
		conflicting := f.lock(f.path("x"))
		if _, err := f.baseDB.ExecContext(ctx, `UPDATE locks SET expires_at = clock_timestamp() + interval '500 milliseconds' WHERE token=$1`, conflicting); err != nil {
			t.Fatal(err)
		}
		holder, pid := f.hold(f.baseDB, f.path("x"))
		err := f.whileHeld(holder, pid, func() {
			for {
				var expired bool
				if err := f.baseDB.QueryRowContext(ctx, `SELECT expires_at < clock_timestamp() FROM locks WHERE token=$1`, conflicting).Scan(&expired); err != nil {
					t.Fatal(err)
				}
				if expired {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}, func() error {
			_, err := f.base.CreateLockAndState(ctx, newLock(f), nil, nil)
			return err
		})
		if err != nil {
			t.Fatalf("CreateLockAndState() error = %v, want the lock created once the conflicting one expired", err)
		}
	})
	t.Run("timeout runs from the creation", func(t *testing.T) {
		f := newLockStateFixture(t)
		holder, pid := f.hold(f.baseDB, f.path("x"))
		var released time.Time
		var created *Lock
		err := f.whileHeld(holder, pid, func() {
			time.Sleep(1500 * time.Millisecond)
			if err := f.baseDB.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&released); err != nil {
				t.Fatal(err)
			}
		}, func() error {
			var err error
			created, err = f.base.CreateLockAndState(ctx, newLock(f), nil, nil)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if want := released.Add(60 * time.Second); created.ExpiresAt.Before(want) {
			t.Fatalf("created lock expires at %v, before %v: its timeout ran from before the creation", created.ExpiresAt, want)
		}
	})
}

// An UNLOCK or LOCK refresh acts on the lock its token names only while the
// lock is still rooted at the resource the request was authorized against. A
// lock a MOVE or a pending path's migration took elsewhere, before the
// request read its path or while it waited for it, fails the request with
// ErrResourceStateChanged, on which the request authorizes it again where it
// now is, and is left as it was.
func TestPostgres_UnlockAndRefreshRefuseALockMovedOffTheirRoot(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		op   func(f *lockStateFixture, token, root string) error
	}{
		{name: "UNLOCK", op: func(f *lockStateFixture, token, root string) error {
			return f.base.DeleteLockAndState(ctx, token, root, nil)
		}},
		{name: "LOCK refresh", op: func(f *lockStateFixture, token, root string) error {
			_, err := f.base.RefreshLockAndState(ctx, token, root, 99, nil)
			return err
		}},
	} {
		for _, whileWaiting := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s moved while waiting %v", tc.name, whileWaiting), func(t *testing.T) {
				f := newLockStateFixture(t)
				root, moved := f.path("x"), f.path("y")
				token := f.lock(root)
				var err error
				if whileWaiting {
					holder, pid := f.hold(f.baseDB, root)
					f.exec(holder, `UPDATE locks SET resource_path=$1 WHERE token=$2`, moved, token)
					err = f.whileHeld(holder, pid, nil, func() error { return tc.op(f, token, root) })
				} else {
					if err := f.base.Locks.MoveResourcePath(ctx, root, moved); err != nil {
						t.Fatal(err)
					}
					err = tc.op(f, token, root)
				}
				if !errors.Is(err, ErrResourceStateChanged) || errors.Is(err, ErrLockTokenWithdrawn) {
					t.Fatalf("error = %v, want ErrResourceStateChanged", err)
				}
				lock, err := f.base.Locks.GetByToken(ctx, token)
				if err != nil {
					t.Fatal(err)
				}
				if lock == nil || lock.ResourcePath != moved || lock.TimeoutSeconds != 3600 {
					t.Fatalf("lock = %#v, want it left on %s with its timeout", lock, moved)
				}
			})
		}
	}
}

// UNLOCK removes only an active lock: one whose expiry has passed, before the
// UNLOCK read it or while it waited for its path, names no lock (RFC 4918
// §9.11.1), and the UNLOCK reports it missing rather than succeeding. The
// repository's own Delete still removes an expired lock.
func TestPostgres_UnlockOfAnExpiredLockReportsItMissing(t *testing.T) {
	ctx := context.Background()
	for _, whileWaiting := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired while waiting %v", whileWaiting), func(t *testing.T) {
			f := newLockStateFixture(t)
			root := f.path("x")
			token := f.lock(root)
			expire := func() {
				if _, err := f.baseDB.ExecContext(ctx, `UPDATE locks SET expires_at = clock_timestamp() - interval '1 millisecond' WHERE token=$1`, token); err != nil {
					t.Fatal(err)
				}
			}
			var err error
			if whileWaiting {
				holder, pid := f.hold(f.baseDB, root)
				err = f.whileHeld(holder, pid, expire, func() error { return f.base.DeleteLockAndState(ctx, token, root, nil) })
			} else {
				expire()
				err = f.base.DeleteLockAndState(ctx, token, root, nil)
			}
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("DeleteLockAndState() error = %v, want ErrNotFound", err)
			}
			if err := f.base.Locks.Delete(ctx, token); err != nil {
				t.Fatalf("Locks.Delete() of an expired lock = %v, want nil", err)
			}
			if f.lockExists(token) {
				t.Fatal("Locks.Delete() left the expired lock")
			}
		})
	}
}

// A LOCK whose Request-URI resolved to a legacy member, stored under a name
// other than the URL's own, locks it only while no member has the URL's own
// name: a member created under it, while the LOCK waits on the collection a
// writer of the member holds, now answers at the URL, and the LOCK is
// refused with ErrResourceStateChanged and records nothing.
func TestPostgres_LockOfALegacyMemberRefusedOnceAMemberTakesItsURL(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	legacy, err := f.base.Events.Upsert(ctx, Event{CalendarID: f.calendar, UID: "legacy-x", ResourceName: "x", RawICAL: postgresCalendarObject("legacy-x", "x"), ETag: "etag-x"})
	if err != nil {
		t.Fatal(err)
	}
	exists := true
	lock := Lock{
		Token: "opaquelocktoken:legacy-" + f.schema, ResourcePath: f.path("x"), UserID: f.userID,
		LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 60,
		ExpectedTargetExists: &exists, ExpectedCollection: CollectionKindCalendar, ExpectedCollectionID: f.calendar,
		ExpectedResourceState: &DAVResourceState{Exists: true, ID: legacy.ID, UID: legacy.UID, ResourceName: "x", ETag: legacy.ETag, RawData: legacy.RawICAL},
		ExpectedAbsentMember:  "x.txt",
	}

	holder, pid := f.hold(f.baseDB, calendarCollectionLockPath(f.calendar))
	f.exec(holder, `INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag) VALUES ($1, 'exact-x', 'x.txt', $2, 'etag-x-txt')`, f.calendar, postgresCalendarObject("exact-x", "x.txt"))
	err = f.whileHeld(holder, pid, nil, func() error {
		_, err := f.base.CreateLockAndState(ctx, lock, nil, nil)
		return err
	})
	if !errors.Is(err, ErrResourceStateChanged) {
		t.Fatalf("error = %v, want ErrResourceStateChanged", err)
	}
	if f.lockExists(lock.Token) {
		t.Fatal("the legacy member was locked through a URL another member now answers at")
	}
}

// A write relying on how a URL named a resource holds the path a collection
// created under the URL's segment takes, and commits only while the URL still
// names that resource: a calendar created under the segment while the write
// waits takes the URL from the calendar it named by display name, a member
// created under the URL's own name takes it from the member it reached by its
// legacy name, and either fails the write with ErrLockTokenWithdrawn. A URL
// left alone lets the write through, and so does one taken from a member
// concealed from the requester by another they may not read either; one they
// may read fails the write.
func TestPostgres_WriteRelyingOnAURLBindingFailsOnceItChanges(t *testing.T) {
	ctx := context.Background()
	// concealed pins b.txt as unreadable, decided readable by any entry
	// stored at it.
	concealed := func(f *lockStateFixture) map[string]*VisibilityPin {
		return map[string]*VisibilityPin{"b.txt": NewVisibilityPin([]string{f.path("b.txt")}, nil, false, func(entries []ACLEntry) bool { return len(entries) != 0 })}
	}
	exactMember := func(f *lockStateFixture) string {
		return fmt.Sprintf(`INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag) VALUES (%d, 'exact', 'b.txt', %s, 'etag-exact')`,
			f.calendar, pq.QuoteLiteral(postgresCalendarObject("exact", "exact")))
	}
	for _, tc := range []struct {
		name string
		// binding is what the URL named, held the path the change holds,
		// and change what it writes, nothing when empty; stillNamed reports
		// that the URL names what the write relied on despite it.
		binding    func(f *lockStateFixture) URLBinding
		held       func(f *lockStateFixture) string
		change     func(f *lockStateFixture) string
		stillNamed bool
	}{
		{
			name: "calendar segment taken by a new calendar's slug",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "locks", CollectionID: f.calendar}
			},
			held: func(f *lockStateFixture) string { return fmt.Sprintf("/dav/calendars/.pending/%d/locks", f.userID) },
			change: func(f *lockStateFixture) string {
				return fmt.Sprintf(`INSERT INTO calendars (user_id, name, slug) VALUES (%d, 'New', 'locks')`, f.userID)
			},
		},
		{
			name: "calendar segment left alone",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "locks", CollectionID: f.calendar}
			},
			held: func(f *lockStateFixture) string { return fmt.Sprintf("/dav/calendars/.pending/%d/locks", f.userID) },
		},
		{
			name: "legacy member name taken by an exact member",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, CollectionID: f.calendar, MemberNames: []string{"b.txt", "b"}, MemberFallback: "b.txt", Member: "b"}
			},
			held: func(f *lockStateFixture) string { return f.path("b.txt") },
			change: func(f *lockStateFixture) string {
				return fmt.Sprintf(`INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag) VALUES (%d, 'exact', 'b.txt', %s, 'etag-exact')`,
					f.calendar, pq.QuoteLiteral(postgresCalendarObject("exact", "exact")))
			},
		},
		{
			name: "legacy member name left alone",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, CollectionID: f.calendar, MemberNames: []string{"b.txt", "b"}, MemberFallback: "b.txt", Member: "b"}
			},
			held: func(f *lockStateFixture) string { return f.path("b.txt") },
		},
		{
			name: "concealed legacy member name taken by a concealed exact member",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, CollectionID: f.calendar, MemberNames: []string{"b.txt", "b"}, MemberFallback: "b.txt", Member: "b", Concealed: concealed(f)}
			},
			held:       func(f *lockStateFixture) string { return f.path("b.txt") },
			change:     exactMember,
			stillNamed: true,
		},
		{
			name: "concealed legacy member name taken by a readable exact member",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, CollectionID: f.calendar, MemberNames: []string{"b.txt", "b"}, MemberFallback: "b.txt", Member: "b", Concealed: concealed(f)}
			},
			held: func(f *lockStateFixture) string { return f.path("b.txt") },
			change: func(f *lockStateFixture) string {
				return exactMember(f) + fmt.Sprintf(`; INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order) VALUES (%s, '/dav/principals/2', TRUE, 'read', 0)`, pq.QuoteLiteral(f.path("b.txt")))
			},
		},
		{
			name: "concealed legacy member name taken by an exact member without a pin",
			binding: func(f *lockStateFixture) URLBinding {
				return URLBinding{Kind: CollectionKindCalendar, CollectionID: f.calendar, MemberNames: []string{"b.txt", "b"}, MemberFallback: "b.txt", Member: "b", Concealed: map[string]*VisibilityPin{}}
			},
			held:   func(f *lockStateFixture) string { return f.path("b.txt") },
			change: exactMember,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			for _, name := range []string{"a", "b"} {
				if _, err := f.base.Events.Upsert(ctx, Event{CalendarID: f.calendar, UID: name, ResourceName: name, RawICAL: postgresCalendarObject(name, name), ETag: "etag-" + name}); err != nil {
					t.Fatal(err)
				}
			}
			binding := tc.binding(f)
			requirement := []LockPrecondition{{ResourcePath: f.path("b"), ReadOnly: true, Binding: &binding}}
			holder, pid := f.hold(f.baseDB, tc.held(f))
			if tc.change != nil {
				f.exec(holder, tc.change(f))
			}
			err := f.whileHeld(holder, pid, nil, func() error {
				return f.rr.SetACLAndState(ctx, f.path("a"), []ACLEntry{{PrincipalHref: "/dav/principals/2", IsGrant: true, Privilege: "read"}}, ACLResourceExpectation{}, requirement)
			})
			entries, listErr := f.base.ACLEntries.ListByResource(ctx, f.path("a"))
			if listErr != nil {
				t.Fatal(listErr)
			}
			if tc.change == nil || tc.stillNamed {
				if err != nil || len(entries) == 0 {
					t.Fatalf("error = %v, %d entries; want the write to commit while the URL names what it named", err, len(entries))
				}
				return
			}
			if !errors.Is(err, ErrLockTokenWithdrawn) || len(entries) != 0 {
				t.Fatalf("error = %v, %d entries; want ErrLockTokenWithdrawn and nothing written", err, len(entries))
			}
		})
	}
}

// A write relying on how a URL's collection segment named a calendar holds
// that segment against every write that could make it name another one: a
// rename of any of the user's calendars into the segment, by PROPPATCH, the
// repository the UI renames through, or a new calendar taking it, waits until
// the relying write commits, so the write's check of the binding and its
// commit cannot interleave with it. A rename to another name does not wait.
func TestPostgres_RenameIntoATaggedSegmentWaitsForTheWriteRelyingOnIt(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		rename func(ctx context.Context, f *lockStateFixture, calendar int64, name string) error
	}{
		{name: "calendar repository rename", rename: func(ctx context.Context, f *lockStateFixture, calendar int64, name string) error {
			return f.base.Calendars.Rename(ctx, f.userID, calendar, name)
		}},
		{name: "calendar repository update", rename: func(ctx context.Context, f *lockStateFixture, calendar int64, name string) error {
			return f.base.Calendars.Update(ctx, f.userID, calendar, name, nil, nil, nil)
		}},
		{name: "calendar repository property update", rename: func(ctx context.Context, f *lockStateFixture, calendar int64, name string) error {
			return f.base.Calendars.UpdateProperties(ctx, calendar, CalendarProperties{Name: name})
		}},
		{name: "calendar rename with lock preconditions", rename: func(ctx context.Context, f *lockStateFixture, calendar int64, name string) error {
			return f.base.RenameCalendarAndState(ctx, f.userID, calendar, name, nil, false, nil)
		}},
		{name: "calendar PROPPATCH", rename: func(ctx context.Context, f *lockStateFixture, calendar int64, name string) error {
			cal, err := f.base.Calendars.GetByID(ctx, calendar)
			if err != nil {
				return err
			}
			return f.base.PatchCalendarProperties(ctx, calendar, CalendarPatchBase{Properties: cal.Properties()}, CalendarProperties{Name: name}, calendarCollectionLockPath(calendar), nil, nil, nil)
		}},
		{name: "calendar created", rename: func(ctx context.Context, f *lockStateFixture, _ int64, name string) error {
			_, err := f.base.Calendars.Create(ctx, Calendar{UserID: f.userID, Name: name})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			other, err := f.base.Calendars.Create(ctx, Calendar{UserID: f.userID, Name: "Other"})
			if err != nil {
				t.Fatal(err)
			}
			// The relying write's URL names the fixture's calendar by its
			// name.
			binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "locks", CollectionID: f.calendar}
			holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			relying := []LockPrecondition{{ResourcePath: f.path("a"), ReadOnly: true, Binding: &binding}}
			if err := serializeLockPreconditionsTx(ctx, holder, relying, nil); err != nil {
				t.Fatal(err)
			}
			if err := validateStatePinsTx(ctx, holder, relying); err != nil {
				t.Fatalf("binding check before any rename = %v, want it to hold", err)
			}

			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := tc.rename(bounded, f, other.ID, "Elsewhere"); err != nil {
				t.Fatalf("rename to another name while the binding is held = %v, want it done without waiting", err)
			}

			var pid int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			if err := f.whileHeld(holder, pid, nil, func() error { return tc.rename(ctx, f, other.ID, binding.Segment) }); err != nil {
				t.Fatalf("rename into the tagged segment = %v, want it done once the relying write commits", err)
			}
		})
	}
}

// A segment naming a calendar by name or slug names one the user can reach,
// own or shared with them through an ACL, and one no other calendar of theirs
// shares the segment with; an address book segment names one of their own.
// An ACL write on another user's calendar can make the segment name it, and a
// delete can leave it naming another collection, or none. Such a write waits,
// as a rename does, for a write relying on what the segment names: it holds
// the naming locks of the collection it writes. The same write on a
// collection of another name does not wait.
func TestPostgres_ACLWriteOrDeleteOfATaggedCollectionWaitsForTheWriteRelyingOnIt(t *testing.T) {
	ctx := context.Background()
	newCalendar := func(f *lockStateFixture, userID int64, name string) int64 {
		cal, err := f.base.Calendars.Create(ctx, Calendar{UserID: userID, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return cal.ID
	}
	newBook := func(f *lockStateFixture, name string) int64 {
		book, err := f.base.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return book.ID
	}
	// sharedByAnother is how the user's URL named nothing while another
	// user's calendars carry its segment, and returns them by name.
	sharedByAnother := func(f *lockStateFixture) (URLBinding, string, map[string]int64) {
		owner, err := f.base.Users.UpsertOAuthUser(ctx, "subject-owner", "owner@example.test", "Owner", "Owner")
		if err != nil {
			t.Fatal(err)
		}
		ids := map[string]int64{"Tagged": newCalendar(f, owner.ID, "Tagged"), "Other": newCalendar(f, owner.ID, "Other")}
		binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "Tagged"}
		return binding, fmt.Sprintf("/dav/calendars/.pending/%d/Tagged", f.userID), ids
	}
	grant := func(f *lockStateFixture) []ACLEntry {
		return []ACLEntry{{PrincipalHref: fmt.Sprintf("/dav/principals/%d", f.userID), IsGrant: true, Privilege: "read"}}
	}
	// ambiguous is how the user's URL named none of their two calendars
	// carrying its segment, and returns one of them, and one of another name.
	ambiguous := func(f *lockStateFixture) (URLBinding, string, map[string]int64) {
		ids := map[string]int64{"Tagged": newCalendar(f, f.userID, "Tagged"), "Other": newCalendar(f, f.userID, "Other")}
		newCalendar(f, f.userID, "Tagged")
		newCalendar(f, f.userID, "Other")
		binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "Tagged"}
		return binding, fmt.Sprintf("/dav/calendars/.pending/%d/Tagged", f.userID), ids
	}
	// ownBook is how the user's URL named their address book carrying its
	// segment.
	ownBook := func(f *lockStateFixture) (URLBinding, string, map[string]int64) {
		ids := map[string]int64{"Tagged": newBook(f, "Tagged"), "Other": newBook(f, "Other")}
		binding := URLBinding{Kind: CollectionKindAddressBook, UserID: f.userID, Segment: "Tagged", CollectionID: ids["Tagged"]}
		return binding, MemberStatePath(addressBookCollectionLockPath(ids["Tagged"]), "b"), ids
	}
	for _, tc := range []struct {
		name    string
		prepare func(f *lockStateFixture) (URLBinding, string, map[string]int64)
		write   func(ctx context.Context, f *lockStateFixture, id int64) error
	}{
		{name: "calendar ACL set", prepare: sharedByAnother, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.ACLEntries.SetACL(ctx, calendarCollectionLockPath(id), grant(f))
		}},
		{name: "calendar member ACL set", prepare: sharedByAnother, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.ACLEntries.SetACL(ctx, MemberStatePath(calendarCollectionLockPath(id), "member"), grant(f))
		}},
		{name: "calendar ACL update", prepare: sharedByAnother, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.ACLEntries.UpdateACL(ctx, calendarCollectionLockPath(id), func([]ACLEntry) ([]ACLEntry, error) { return grant(f), nil })
		}},
		{name: "calendar share revoked", prepare: sharedByAnother, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.ACLEntries.RevokePrincipalGrants(ctx, calendarCollectionLockPath(id), fmt.Sprintf("/dav/principals/%d", f.userID), []string{"read"})
		}},
		{name: "calendar ACL method", prepare: sharedByAnother, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.SetACLAndState(ctx, calendarCollectionLockPath(id), grant(f), ACLResourceExpectation{}, nil)
		}},
		{name: "calendar ACL updated with lock preconditions", prepare: sharedByAnother, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.UpdateACLAndState(ctx, calendarCollectionLockPath(id), nil, func([]ACLEntry) ([]ACLEntry, error) { return grant(f), nil })
		}},
		{name: "calendar repository delete", prepare: ambiguous, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.Calendars.Delete(ctx, f.userID, id)
		}},
		{name: "calendar collection DELETE", prepare: ambiguous, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			cal, err := f.base.Calendars.GetByID(ctx, id)
			if err != nil {
				return err
			}
			_, err = f.base.TransferCalendarCollection(ctx, CalendarCollectionTransfer{
				Operation: CalendarCollectionDelete, SourceID: id, ExpectedSourceCTag: cal.CTag,
				SourceStatePath: calendarCollectionLockPath(id),
			})
			return err
		}},
		{name: "address book repository delete", prepare: ownBook, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.AddressBooks.Delete(ctx, f.userID, id)
		}},
		{name: "address book collection DELETE", prepare: ownBook, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.DeleteAddressBookAndState(ctx, f.userID, id, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			binding, resourcePath, ids := tc.prepare(f)
			holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			relying := []LockPrecondition{{ResourcePath: resourcePath, ReadOnly: true, Binding: &binding}}
			if err := serializeLockPreconditionsTx(ctx, holder, relying, nil); err != nil {
				t.Fatal(err)
			}
			if err := validateStatePinsTx(ctx, holder, relying); err != nil {
				t.Fatalf("binding check before the write = %v, want it to hold", err)
			}

			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := tc.write(bounded, f, ids["Other"]); err != nil {
				t.Fatalf("write to a collection of another name while the binding is held = %v, want it done without waiting", err)
			}

			var pid int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			if err := f.whileHeld(holder, pid, nil, func() error { return tc.write(ctx, f, ids["Tagged"]) }); err != nil {
				t.Fatalf("write to the tagged collection = %v, want it done once the relying write commits", err)
			}
		})
	}
}

// A write holding a calendar's naming locks reads the calendar's names before
// it takes them. A rename committed between that read and the acquisition
// leaves it holding the old name's lock with the calendar's path; it then
// starts over rather than wait for the new name's lock while holding the
// path, which a write relying on the new name, holding it and waiting for the
// path, would close a deadlock with. Both writes commit.
func TestPostgres_WriteRestartsWhenItsCollectionIsRenamedBeforeItsNamingLocks(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	cal, err := f.base.Calendars.Create(ctx, Calendar{UserID: f.userID, Name: "Old"})
	if err != nil {
		t.Fatal(err)
	}
	collection := calendarCollectionLockPath(cal.ID)
	// The relying write takes the new name's lock before the calendar's path,
	// so it holds it while waiting for the path the renamed write holds.
	renamed := ""
	for i := range 1000 {
		// FNV-1a leaves a key's high bits to a name's leading bytes, so
		// the names vary there.
		name := fmt.Sprintf("%dNew", i)
		if davPathLockKey(collectionSegmentLockPath(CollectionKindCalendar, name)) < davPathLockKey(collection) {
			renamed = name
			break
		}
	}
	if renamed == "" {
		t.Fatal("no name locks ahead of the calendar's path")
	}

	relying := make(chan error, 1)
	reads, renaming := 0, false
	collectionNamingReadHook = func() {
		// The rename reads the calendar's names too; only the SetACL's reads
		// are counted.
		if renaming {
			return
		}
		reads++
		switch reads {
		case 1:
			renaming = true
			if err := f.base.Calendars.Rename(ctx, f.userID, cal.ID, renamed); err != nil {
				t.Errorf("rename: %v", err)
			}
			renaming = false
		case 2:
			holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
			if err != nil {
				t.Errorf("begin relying write: %v", err)
				return
			}
			var pid int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Errorf("relying write pid: %v", err)
				return
			}
			binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: renamed, CollectionID: cal.ID}
			go func() {
				defer holder.Rollback()
				err := serializeLockPreconditionsTx(ctx, holder, []LockPrecondition{{ResourcePath: MemberStatePath(collection, "b"), ReadOnly: true, Binding: &binding}}, nil)
				if err == nil {
					err = validateStatePinsTx(ctx, holder, []LockPrecondition{{ResourcePath: MemberStatePath(collection, "b"), ReadOnly: true, Binding: &binding}})
				}
				if err == nil {
					err = holder.Commit()
				}
				relying <- err
			}()
			deadline := time.Now().Add(10 * time.Second)
			for {
				var blocked bool
				if err := f.baseDB.QueryRowContext(ctx, `SELECT cardinality(pg_blocking_pids($1)) > 0`, pid).Scan(&blocked); err != nil {
					t.Errorf("blocking pids: %v", err)
					return
				}
				if blocked {
					return
				}
				if time.Now().After(deadline) {
					t.Error("the relying write never waited for the calendar's path")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
	t.Cleanup(func() { collectionNamingReadHook = nil })

	grant := []ACLEntry{{PrincipalHref: "/dav/principals/99", IsGrant: true, Privilege: "read"}}
	if err := f.base.ACLEntries.SetACL(ctx, collection, grant); err != nil {
		t.Fatalf("SetACL() on a calendar renamed before its naming locks = %v, want it committed", err)
	}
	if err := <-relying; err != nil {
		t.Fatalf("relying write = %v, want it committed", err)
	}
	entries, err := f.base.ACLEntries.ListByResource(ctx, collection)
	if err != nil || len(entries) != 1 {
		t.Fatalf("ACL entries = %v, %v; want the one SetACL wrote", entries, err)
	}
}

// A write that keeps a collection's name changes nothing a URL's segment
// names, so it takes no naming lock: editing the colour or description of
// one user's calendar named Default, or the display name of their address
// book named Default, does not wait for another write holding the naming lock
// of Default, as every user's default collection shares it.
func TestPostgres_WriteKeepingACollectionsNameTakesNoNamingLock(t *testing.T) {
	ctx := context.Background()
	color := "#00aa00"
	for _, tc := range []struct {
		name  string
		kind  string
		write func(ctx context.Context, f *lockStateFixture, id int64) error
	}{
		{name: "calendar PROPPATCH", kind: CollectionKindCalendar, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			cal, err := f.base.Calendars.GetByID(ctx, id)
			if err != nil {
				return err
			}
			return f.base.PatchCalendarProperties(ctx, id, CalendarPatchBase{Properties: cal.Properties()}, CalendarProperties{Name: "Default", Color: &color}, calendarCollectionLockPath(id), nil, nil, nil)
		}},
		{name: "calendar rename with lock preconditions", kind: CollectionKindCalendar, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.RenameCalendarAndState(ctx, f.userID, id, "Default", &color, true, nil)
		}},
		{name: "calendar repository update", kind: CollectionKindCalendar, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.Calendars.Update(ctx, f.userID, id, "Default", nil, nil, &color)
		}},
		{name: "calendar repository property update", kind: CollectionKindCalendar, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.Calendars.UpdateProperties(ctx, id, CalendarProperties{Name: "Default", Color: &color})
		}},
		{name: "calendar repository rename", kind: CollectionKindCalendar, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.Calendars.Rename(ctx, f.userID, id, "Default")
		}},
		{name: "address book PROPPATCH", kind: CollectionKindAddressBook, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			label := "Everyone"
			return f.base.PatchAddressBookProperties(ctx, id, AddressBookPatchBase{}, AddressBookProperties{DisplayName: &label}, addressBookCollectionLockPath(id), nil, nil, nil)
		}},
		{name: "address book display name set by the UI", kind: CollectionKindAddressBook, write: func(ctx context.Context, f *lockStateFixture, id int64) error {
			return f.base.SetAddressBookDisplayNameAndState(ctx, f.userID, id, "Everyone", nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			var id int64
			if tc.kind == CollectionKindCalendar {
				cal, err := f.base.Calendars.Create(ctx, Calendar{UserID: f.userID, Name: "Default"})
				if err != nil {
					t.Fatal(err)
				}
				id = cal.ID
			} else {
				book, err := f.base.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: "Default"})
				if err != nil {
					t.Fatal(err)
				}
				id = book.ID
			}
			holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			if err := acquireDAVPathLocks(ctx, holder, collectionSegmentLockPath(tc.kind, "Default")); err != nil {
				t.Fatal(err)
			}
			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := tc.write(bounded, f, id); err != nil {
				t.Fatalf("write keeping the name Default while its naming lock is held = %v, want it done without waiting", err)
			}
		})
	}
}

// A member's ACL entries move with it, and an entry granting a user access to
// a member makes its calendar reachable to them, so a URL's segment can name
// the calendar a member carrying entries is moved into, or stop naming the one
// it leaves. Such a move waits, as a rename does, for a write relying on what
// the segment names: it holds both calendars' naming locks. The same move
// into a calendar of another name does not wait.
func TestPostgres_MoveOfAMemberCarryingACLEntriesWaitsForTheWriteRelyingOnItsCalendar(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		move func(ctx context.Context, f *lockStateFixture, from, to int64, member string) error
	}{
		{name: "DAV MOVE", move: func(ctx context.Context, f *lockStateFixture, from, to int64, member string) error {
			_, err := f.base.TransferCalendarObject(ctx, CalendarObjectTransfer{
				Operation: CalendarObjectMove, SourceCalendarID: from, SourceUID: member, SourceResourceName: member,
				ExpectedSourceETag: "etag-" + member, DestinationCalendarID: to, DestinationResourceName: member,
				RawICAL: postgresCalendarObject(member, member), Metadata: transferMetadata(member),
				SourceStatePath:      MemberStatePath(calendarCollectionLockPath(from), member),
				DestinationStatePath: MemberStatePath(calendarCollectionLockPath(to), member),
			})
			return err
		}},
		{name: "repository move", move: func(ctx context.Context, f *lockStateFixture, from, to int64, member string) error {
			return f.base.MoveEventAndState(ctx, from, to, member, member,
				MemberStatePath(calendarCollectionLockPath(from), member), MemberStatePath(calendarCollectionLockPath(to), member), "")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			owner, err := f.base.Users.UpsertOAuthUser(ctx, "subject-owner", "owner@example.test", "Owner", "Owner")
			if err != nil {
				t.Fatal(err)
			}
			calendar := func(name string) int64 {
				cal, err := f.base.Calendars.Create(ctx, Calendar{UserID: owner.ID, Name: name})
				if err != nil {
					t.Fatal(err)
				}
				return cal.ID
			}
			source, tagged, other := calendar("Source"), calendar("Tagged"), calendar("Elsewhere")
			for _, member := range []string{"a", "b"} {
				if _, err := f.base.Events.Upsert(ctx, Event{CalendarID: source, UID: member, ResourceName: member, RawICAL: postgresCalendarObject(member, member), ETag: "etag-" + member}); err != nil {
					t.Fatal(err)
				}
				grant := []ACLEntry{{PrincipalHref: fmt.Sprintf("/dav/principals/%d", f.userID), IsGrant: true, Privilege: "read"}}
				if err := f.base.ACLEntries.SetACL(ctx, MemberStatePath(calendarCollectionLockPath(source), member), grant); err != nil {
					t.Fatal(err)
				}
			}
			// The user's URL named nothing: no calendar they can reach carries
			// its segment.
			binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "Tagged"}
			relying := []LockPrecondition{{ResourcePath: fmt.Sprintf("/dav/calendars/.pending/%d/Tagged", f.userID), ReadOnly: true, Binding: &binding}}
			holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			if err := serializeLockPreconditionsTx(ctx, holder, relying, nil); err != nil {
				t.Fatal(err)
			}
			if err := validateStatePinsTx(ctx, holder, relying); err != nil {
				t.Fatalf("binding check before the move = %v, want it to hold", err)
			}

			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := tc.move(bounded, f, source, other, "a"); err != nil {
				t.Fatalf("move into a calendar of another name while the binding is held = %v, want it done without waiting", err)
			}
			var pid int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			if err := f.whileHeld(holder, pid, nil, func() error { return tc.move(ctx, f, source, tagged, "b") }); err != nil {
				t.Fatalf("move into the tagged calendar = %v, want it done once the relying write commits", err)
			}
		})
	}
}

// An entry granting a user access to a member makes its calendar reachable
// to them, so removing a member carrying entries can change what one of
// their URL segments names: two shared calendars of one name tie for it until
// the member making one of them reachable goes. Such a removal waits, as a
// rename does, for a write relying on what the segment names: it holds the
// calendar's naming locks. Removing a member carrying no entries does not
// wait.
func TestPostgres_RemovalOfAMemberCarryingACLEntriesWaitsForTheWriteRelyingOnItsCalendar(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		remove func(ctx context.Context, f *lockStateFixture, calendarID, otherID int64, member string) error
	}{
		{name: "DELETE", remove: func(ctx context.Context, f *lockStateFixture, calendarID, _ int64, member string) error {
			return f.base.DeleteEventAndState(ctx, calendarID, DAVResourceState{Exists: true, UID: member, ResourceName: member, ETag: "etag-" + member, RawData: postgresCalendarObject(member, member)},
				MemberStatePath(calendarCollectionLockPath(calendarID), member), nil)
		}},
		{name: "COPY overwriting it", remove: func(ctx context.Context, f *lockStateFixture, calendarID, otherID int64, member string) error {
			_, err := f.base.TransferCalendarObject(ctx, CalendarObjectTransfer{
				Operation: CalendarObjectCopy, SourceCalendarID: otherID, SourceUID: "copied-" + member, SourceResourceName: "copied-" + member,
				ExpectedSourceETag: "etag-copied-" + member, DestinationCalendarID: calendarID, DestinationResourceName: member,
				ExpectedDestination: CalendarObjectTransferState{Exists: true, UID: member, ETag: "etag-" + member}, Overwrite: true,
				RawICAL: postgresCalendarObject("copied-"+member, "copied-"+member), ETag: "etag-copy", Metadata: transferMetadata(member),
				SourceStatePath:      MemberStatePath(calendarCollectionLockPath(otherID), "copied-"+member),
				DestinationStatePath: MemberStatePath(calendarCollectionLockPath(calendarID), member),
			})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLockStateFixture(t)
			owner, err := f.base.Users.UpsertOAuthUser(ctx, "subject-owner", "owner@example.test", "Owner", "Owner")
			if err != nil {
				t.Fatal(err)
			}
			calendar := func(name string) int64 {
				cal, err := f.base.Calendars.Create(ctx, Calendar{UserID: owner.ID, Name: name})
				if err != nil {
					t.Fatal(err)
				}
				return cal.ID
			}
			event := func(calendarID int64, member string, granted bool) {
				if _, err := f.base.Events.Upsert(ctx, Event{CalendarID: calendarID, UID: member, ResourceName: member, RawICAL: postgresCalendarObject(member, member), ETag: "etag-" + member}); err != nil {
					t.Fatal(err)
				}
				if !granted {
					return
				}
				grant := []ACLEntry{{PrincipalHref: fmt.Sprintf("/dav/principals/%d", f.userID), IsGrant: true, Privilege: "read"}}
				if err := f.base.ACLEntries.SetACL(ctx, MemberStatePath(calendarCollectionLockPath(calendarID), member), grant); err != nil {
					t.Fatal(err)
				}
			}
			first, second, other := calendar("Tagged"), calendar("Tagged"), calendar("Other")
			event(first, "granted", true)
			event(first, "plain", false)
			event(second, "granted", true)
			event(other, "copied-granted", false)
			event(other, "copied-plain", false)

			// Both calendars named Tagged are reachable to the user through a
			// member, so the segment names neither.
			binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: "Tagged"}
			relying := []LockPrecondition{{ResourcePath: fmt.Sprintf("/dav/calendars/.pending/%d/Tagged", f.userID), ReadOnly: true, Binding: &binding}}
			holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			if err := serializeLockPreconditionsTx(ctx, holder, relying, nil); err != nil {
				t.Fatal(err)
			}
			if err := validateStatePinsTx(ctx, holder, relying); err != nil {
				t.Fatalf("binding check before the removal = %v, want it to hold", err)
			}

			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := tc.remove(bounded, f, first, other, "plain"); err != nil {
				t.Fatalf("removal of a member carrying no ACL entries while the binding is held = %v, want it done without waiting", err)
			}
			var pid int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			if err := f.whileHeld(holder, pid, nil, func() error { return tc.remove(ctx, f, first, other, "granted") }); err != nil {
				t.Fatalf("removal of the member granting the user access = %v, want it done once the relying write commits", err)
			}
		})
	}
}

// A rename takes a name from a calendar as well as giving it one, which can
// change what a URL's segment matching the old name names: two calendars named
// Tagged tie for the segment Tagged until one of them is renamed, and a
// calendar named Work with the slug home stops answering to Work once renamed
// home, though its new name's segment is one it answered to already. Such a
// rename waits for a write relying on what the segment names: it holds the old
// name's naming locks with the new one's. Renaming another calendar does not
// wait.
func TestPostgres_RenameAwayFromANameWaitsForTheWriteRelyingOnIt(t *testing.T) {
	ctx := context.Background()
	type rename func(ctx context.Context, f *lockStateFixture, id int64, name string) error
	renames := map[string]rename{
		"calendar PROPPATCH": func(ctx context.Context, f *lockStateFixture, id int64, name string) error {
			cal, err := f.base.Calendars.GetByID(ctx, id)
			if err != nil {
				return err
			}
			return f.base.PatchCalendarProperties(ctx, id, CalendarPatchBase{Properties: cal.Properties()}, CalendarProperties{Name: name}, calendarCollectionLockPath(id), nil, nil, nil)
		},
		"calendar rename with lock preconditions": func(ctx context.Context, f *lockStateFixture, id int64, name string) error {
			return f.base.RenameCalendarAndState(ctx, f.userID, id, name, nil, false, nil)
		},
		"calendar repository rename": func(ctx context.Context, f *lockStateFixture, id int64, name string) error {
			return f.base.Calendars.Rename(ctx, f.userID, id, name)
		},
	}
	// run holds the binding of segment for the fixture's user, renames
	// control to Unrelated without waiting, then renames contested to
	// newName, which must wait for the binding.
	run := func(t *testing.T, f *lockStateFixture, segment string, write rename, control, contested int64, newName string) {
		t.Helper()
		binding := URLBinding{Kind: CollectionKindCalendar, UserID: f.userID, Segment: segment}
		relying := []LockPrecondition{{ResourcePath: fmt.Sprintf("/dav/calendars/.pending/%d/%s", f.userID, segment), ReadOnly: true, Binding: &binding}}
		holder, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Rollback()
		if err := serializeLockPreconditionsTx(ctx, holder, relying, nil); err != nil {
			t.Fatal(err)
		}
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := write(bounded, f, control, "Unrelated"); err != nil {
			t.Fatalf("rename of another collection while the binding is held = %v, want it done without waiting", err)
		}
		var pid int
		if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		if err := f.whileHeld(holder, pid, nil, func() error { return write(ctx, f, contested, newName) }); err != nil {
			t.Fatalf("rename away from %s = %v, want it done once the relying write commits", segment, err)
		}
	}
	calendar := func(t *testing.T, f *lockStateFixture, name string) int64 {
		cal, err := f.base.Calendars.Create(ctx, Calendar{UserID: f.userID, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return cal.ID
	}
	for name, write := range renames {
		t.Run(name+" out of a tie", func(t *testing.T) {
			f := newLockStateFixture(t)
			tagged, control := calendar(t, f, "Tagged"), calendar(t, f, "Other")
			calendar(t, f, "Tagged")
			run(t, f, "Tagged", write, control, tagged, "X")
		})
		t.Run(name+" to its own slug", func(t *testing.T) {
			f := newLockStateFixture(t)
			work, control := calendar(t, f, "Work"), calendar(t, f, "Other")
			if _, err := f.baseDB.ExecContext(ctx, `UPDATE calendars SET slug = 'home' WHERE id = $1`, work); err != nil {
				t.Fatal(err)
			}
			run(t, f, "Work", write, control, work, "home")
		})
	}
}
