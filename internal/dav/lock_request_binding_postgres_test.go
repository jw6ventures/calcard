package dav

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// requestBindingFixture is a user's calendar A holding the member x and
// address book Book holding the member alice@example, both stored under
// those legacy names, and the lock, if any, a lockOf placed: an hour-long
// exclusive lock of the user's. It is served by a handler over PostgreSQL.
type requestBindingFixture struct {
	h        *DavServer
	db       *store.Store
	pool     *sql.DB
	user     *store.User
	calendar int64
	book     int64
	token    string
	// root is the lock's root, empty for a fixture without one.
	root string
}

// lockOf is the root and depth of the lock a fixture starts with.
type lockOf func(f *requestBindingFixture) (root, depth string)

// requestBindingSchema is the PostgreSQL schema a test's fixtures share, each
// fixture seeding a user of its own: a schema per fixture made these tests
// among the slowest of the package against a disk-backed PostgreSQL.
type requestBindingSchema struct {
	db       *store.Store
	pool     *sql.DB
	fixtures int
}

func newRequestBindingSchema(t *testing.T) *requestBindingSchema {
	t.Helper()
	s := &requestBindingSchema{}
	s.db = openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
		var err error
		s.pool, err = sql.Open("postgres", dsn)
		return s.pool, err
	})
	return s
}

func (s *requestBindingSchema) newFixture(t *testing.T, lock lockOf) *requestBindingFixture {
	t.Helper()
	s.fixtures++
	// A copy of the shared store, so a fixture replacing a repository with a
	// counting or mutating one leaves every other fixture's alone.
	copied := *s.db
	database := &copied
	ctx := t.Context()
	owner := fmt.Sprintf("binding-owner-%d", s.fixtures)
	user, err := database.Users.UpsertOAuthUser(ctx, owner, owner+"@example.test", "Binding Owner", "Test")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "A"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "legacy-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("legacy-x")), ETag: "x-etag"}); err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Book"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "legacy-alice", ResourceName: "alice@example", RawVCard: buildVCard("3.0", "UID:legacy-alice", "FN:Alice"), ETag: "alice-etag"}); err != nil {
		t.Fatal(err)
	}
	f := &requestBindingFixture{db: database, pool: s.pool, user: user, calendar: cal.ID, book: book.ID, token: fmt.Sprintf("opaquelocktoken:request-binding-%d", s.fixtures)}
	if lock != nil {
		root, depth := lock(f)
		if _, err := database.Locks.Create(ctx, store.Lock{
			Token: f.token, ResourcePath: root, UserID: user.ID, LockScope: "exclusive", LockType: "write",
			Depth: depth, TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		f.root = root
	}
	f.h = NewDavServer(Options{Store: database})
	return f
}

func (f *requestBindingFixture) send(method, target, body string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for key, value := range header {
		req.Header.Set(key, value)
	}
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), f.user)))
	return rr
}

func (f *requestBindingFixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := f.pool.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

// locks is every lock of the fixture's user recorded, expired or not.
func (f *requestBindingFixture) locks(t *testing.T) []store.Lock {
	t.Helper()
	rows, err := f.pool.QueryContext(t.Context(), `SELECT token, resource_path, timeout_seconds FROM locks WHERE user_id=$1`, f.user.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var locks []store.Lock
	for rows.Next() {
		var lock store.Lock
		if err := rows.Scan(&lock.Token, &lock.ResourcePath, &lock.TimeoutSeconds); err != nil {
			t.Fatal(err)
		}
		locks = append(locks, lock)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return locks
}

// assertLock checks that the fixture's lock alone is recorded, on its root
// with timeoutSeconds, or that no lock is when timeoutSeconds is 0.
func (f *requestBindingFixture) assertLock(t *testing.T, timeoutSeconds int) {
	t.Helper()
	locks := f.locks(t)
	if timeoutSeconds == 0 {
		if len(locks) != 0 {
			t.Fatalf("locks = %#v, want none", locks)
		}
		return
	}
	if len(locks) != 1 || locks[0].Token != f.token || locks[0].ResourcePath != f.root || locks[0].TimeoutSeconds != timeoutSeconds {
		t.Fatalf("locks = %#v, want only %s on %s with timeout %d", locks, f.token, f.root, timeoutSeconds)
	}
}

// bindingDomain is how calendars or address books are reached for the
// rebinding cases: a collection by name and an ID, a member by a URL that
// reaches its legacy name, and the writes rebinding those URLs.
type bindingDomain struct {
	name string
	// byName names the legacy member through the collection's name, with a
	// member segment that has no other reading; legacy names it through the
	// collection's ID, with a member segment whose own name no member has.
	byName, legacy func(f *requestBindingFixture) string
	// member is the legacy member's lock root and collection its
	// collection's; legacyETag is the legacy member's entity tag.
	member, collection lockOf
	legacyETag         string
	// rename takes the collection's name away, createExact stores a member
	// under legacy's own name and deleteLegacy removes the legacy member.
	rename, createExact, deleteLegacy func(t *testing.T, f *requestBindingFixture)
	// pending is a collection URL no collection is bound to, and
	// createPending binds a new collection to it.
	pending       string
	createPending func(t *testing.T, f *requestBindingFixture)
}

var bindingDomains = []bindingDomain{
	{
		name:       "calendar",
		byName:     func(*requestBindingFixture) string { return "/dav/calendars/A/x.ics" },
		legacy:     func(f *requestBindingFixture) string { return fmt.Sprintf("/dav/calendars/%d/x.txt", f.calendar) },
		legacyETag: "x-etag",
		member: func(f *requestBindingFixture) (string, string) {
			return objectStatePath(calendarCollectionResourcePath(f.calendar), "x"), "0"
		},
		collection: func(f *requestBindingFixture) (string, string) {
			return calendarCollectionResourcePath(f.calendar), depthInfinity
		},
		rename: func(t *testing.T, f *requestBindingFixture) {
			f.exec(t, `UPDATE calendars SET name='Renamed' WHERE id=$1`, f.calendar)
		},
		createExact: func(t *testing.T, f *requestBindingFixture) {
			if _, err := f.db.Events.Upsert(t.Context(), store.Event{CalendarID: f.calendar, UID: "exact-x", ResourceName: "x.txt", RawICAL: buildCalendarObject(buildVEvent("exact-x")), ETag: "x-txt-etag"}); err != nil {
				t.Fatal(err)
			}
		},
		deleteLegacy: func(t *testing.T, f *requestBindingFixture) {
			f.exec(t, `DELETE FROM events WHERE calendar_id=$1 AND resource_name='x'`, f.calendar)
		},
		pending: "/dav/calendars/New/",
		createPending: func(t *testing.T, f *requestBindingFixture) {
			if _, err := f.db.Calendars.Create(t.Context(), store.Calendar{UserID: f.user.ID, Name: "New"}); err != nil {
				t.Fatal(err)
			}
		},
	},
	{
		name:   "address book",
		byName: func(*requestBindingFixture) string { return "/dav/addressbooks/Book/alice@example.vcf" },
		legacy: func(f *requestBindingFixture) string {
			return fmt.Sprintf("/dav/addressbooks/%d/alice@example.com", f.book)
		},
		legacyETag: "alice-etag",
		member: func(f *requestBindingFixture) (string, string) {
			return objectStatePath(collectionResourcePath(addressBookPrefix, f.book), "alice@example"), "0"
		},
		collection: func(f *requestBindingFixture) (string, string) {
			return collectionResourcePath(addressBookPrefix, f.book), depthInfinity
		},
		rename: func(t *testing.T, f *requestBindingFixture) {
			f.exec(t, `UPDATE address_books SET name='Renamed' WHERE id=$1`, f.book)
		},
		createExact: func(t *testing.T, f *requestBindingFixture) {
			if _, err := f.db.Contacts.Upsert(t.Context(), store.Contact{AddressBookID: f.book, UID: "exact-alice", ResourceName: "alice@example.com", RawVCard: buildVCard("3.0", "UID:exact-alice", "FN:Alice"), ETag: "alice-com-etag"}); err != nil {
				t.Fatal(err)
			}
		},
		deleteLegacy: func(t *testing.T, f *requestBindingFixture) {
			f.exec(t, `DELETE FROM contacts WHERE address_book_id=$1 AND resource_name='alice@example'`, f.book)
		},
		pending: "/dav/addressbooks/New/",
		createPending: func(t *testing.T, f *requestBindingFixture) {
			if _, err := f.db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: f.user.ID, Name: "New"}); err != nil {
				t.Fatal(err)
			}
		},
	},
}

// rebindingRequest is a request whose Request-URI another request rebinds
// after the handler's last read of the locks, once it has resolved and
// checked everything it decides on and before the store acts.
type rebindingRequest struct {
	name   string
	lock   lockOf
	method string
	body   string
	target func(f *requestBindingFixture) string
	header map[string]string
	rebind func(t *testing.T, f *requestBindingFixture)
	want   int
	// timeout is the lock's timeout the request leaves, 0 for no lock.
	timeout int
}

// send sends the request on a fresh fixture once to count its lock reads,
// then on another with the rebinding run right after the last of them.
func (c rebindingRequest) send(t *testing.T, schema *requestBindingSchema) (*requestBindingFixture, *httptest.ResponseRecorder) {
	t.Helper()
	header := func(f *requestBindingFixture) map[string]string {
		expanded := make(map[string]string, len(c.header))
		for key, value := range c.header {
			expanded[key] = strings.ReplaceAll(value, "TOKEN", f.token)
		}
		return expanded
	}
	f := schema.newFixture(t, c.lock)
	counter := &changedAfterLockRead{LockRepository: f.db.Locks}
	f.db.Locks = counter
	if rr := f.send(c.method, c.target(f), c.body, header(f)); rr.Code >= http.StatusMultipleChoices {
		t.Fatalf("uncontended %s = %d: %s", c.method, rr.Code, rr.Body.String())
	}

	f = schema.newFixture(t, c.lock)
	f.db.Locks = &changedAfterLockRead{LockRepository: f.db.Locks, at: counter.reads, change: func() { c.rebind(t, f) }}
	return f, f.send(c.method, c.target(f), c.body, header(f))
}

func runRebindingRequests(t *testing.T, schema *requestBindingSchema, cases []rebindingRequest) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, rr := c.send(t, schema)
			if rr.Code != c.want {
				t.Fatalf("%s = %d, want %d: %s", c.method, rr.Code, c.want, rr.Body.String())
			}
			f.assertLock(t, c.timeout)
		})
	}
}

var (
	newLockHeader     = map[string]string{"Depth": "0"}
	bodyRefreshHeader = map[string]string{"Depth": "0", "If": "(<TOKEN>)", "Timeout": "Second-99"}
	refreshHeader     = map[string]string{"If": "(<TOKEN>)", "Timeout": "Second-99"}
	unlockLockHeader  = map[string]string{"Lock-Token": "<TOKEN>"}
)

// A LOCK, a LOCK refresh, with or without a lockinfo body, or an UNLOCK acts
// on the resource its Request-URI names when the store acts, not on the one
// it resolved earlier. A collection renamed away from the URL's segment, or a
// member created under the URL's own name taking it from the legacy member,
// after the handler's last look leaves the URL naming no resource, or
// another one. The store refuses the request; decided again, it finds the
// URL naming none, 404, or another, 409, and the lock on the legacy member is
// neither created, refreshed nor removed.
func TestPostgres_LockRequestsRefuseARequestURIReboundBeforeTheStoreActs(t *testing.T) {
	schema := newRequestBindingSchema(t)
	for _, d := range bindingDomains {
		t.Run(d.name, func(t *testing.T) {
			runRebindingRequests(t, schema, []rebindingRequest{
				{name: "LOCK, collection renamed", method: "LOCK", body: exclusiveWriteLockBody, target: d.byName, header: newLockHeader, rebind: d.rename, want: http.StatusNotFound},
				{name: "LOCK, member created under the URL's name", method: "LOCK", body: exclusiveWriteLockBody, target: d.legacy, header: newLockHeader, rebind: d.createExact, want: http.StatusConflict},
				{name: "LOCK with a body refreshing its lock, collection renamed", lock: d.member, method: "LOCK", body: exclusiveWriteLockBody, target: d.byName, header: bodyRefreshHeader, rebind: d.rename, want: http.StatusNotFound, timeout: 3600},
				{name: "LOCK with a body refreshing its lock, member created under the URL's name", lock: d.member, method: "LOCK", body: exclusiveWriteLockBody, target: d.legacy, header: bodyRefreshHeader, rebind: d.createExact, want: http.StatusConflict, timeout: 3600},
				{name: "LOCK refresh, collection renamed", lock: d.member, method: "LOCK", target: d.byName, header: refreshHeader, rebind: d.rename, want: http.StatusNotFound, timeout: 3600},
				{name: "LOCK refresh, member created under the URL's name", lock: d.member, method: "LOCK", target: d.legacy, header: refreshHeader, rebind: d.createExact, want: http.StatusConflict, timeout: 3600},
				{name: "UNLOCK, collection renamed", lock: d.member, method: "UNLOCK", target: d.byName, header: unlockLockHeader, rebind: d.rename, want: http.StatusNotFound, timeout: 3600},
				{name: "UNLOCK, member created under the URL's name", lock: d.member, method: "UNLOCK", target: d.legacy, header: unlockLockHeader, rebind: d.createExact, want: http.StatusConflict, timeout: 3600},
			})
		})
	}
}

// A LOCK of a collection URL no collection is bound to is taken on the
// segment's pending path. A collection created under the segment after the
// handler's last look binds the URL to it; the LOCK is refused with 409 and
// records a lock neither on the pending path nor on the new collection.
func TestPostgres_PendingCollectionLockRefusedOnceACollectionTakesTheSegment(t *testing.T) {
	schema := newRequestBindingSchema(t)
	for _, d := range bindingDomains {
		t.Run(d.name, func(t *testing.T) {
			runRebindingRequests(t, schema, []rebindingRequest{{
				name: "LOCK", method: "LOCK", body: exclusiveWriteLockBody,
				target: func(*requestBindingFixture) string { return d.pending },
				header: newLockHeader, rebind: d.createPending, want: http.StatusConflict,
			}})
		})
	}
}

// A depth-infinity lock on a collection covers every member URL in it,
// whichever member the URL reaches: a refresh or UNLOCK through the legacy
// member's URL relies on the collection the URL names, not on the member. A
// member created under the URL's own name, or the legacy member removed,
// after the handler's last look leaves the URL in the lock's scope, and the
// request succeeds as one sent afterwards would. A collection renamed away
// from the URL's segment still refuses it.
func TestPostgres_LockScopedFromItsCollectionIgnoresTheRequestURIsMember(t *testing.T) {
	schema := newRequestBindingSchema(t)
	for _, d := range bindingDomains {
		t.Run(d.name, func(t *testing.T) {
			runRebindingRequests(t, schema, []rebindingRequest{
				{name: "LOCK refresh, member created under the URL's name", lock: d.collection, method: "LOCK", target: d.legacy, header: refreshHeader, rebind: d.createExact, want: http.StatusOK, timeout: 99},
				{name: "LOCK refresh, legacy member removed", lock: d.collection, method: "LOCK", target: d.legacy, header: refreshHeader, rebind: d.deleteLegacy, want: http.StatusOK, timeout: 99},
				{name: "UNLOCK, member created under the URL's name", lock: d.collection, method: "UNLOCK", target: d.legacy, header: unlockLockHeader, rebind: d.createExact, want: http.StatusNoContent},
				{name: "UNLOCK, legacy member removed", lock: d.collection, method: "UNLOCK", target: d.legacy, header: unlockLockHeader, rebind: d.deleteLegacy, want: http.StatusNoContent},
				{name: "LOCK refresh, collection renamed", lock: d.collection, method: "LOCK", target: d.byName, header: refreshHeader, rebind: d.rename, want: http.StatusNotFound, timeout: 3600},
				{name: "UNLOCK, collection renamed", lock: d.collection, method: "UNLOCK", target: d.byName, header: unlockLockHeader, rebind: d.rename, want: http.StatusNotFound, timeout: 3600},
			})
		})
	}
}

// A refresh of a collection's lock through a member URL relies on the
// member only through what its If header list names of it: a list naming the
// legacy member's entity tag beside the lock's token relies on the URL still
// reaching that member, whatever the lock's scope. A member created under the
// URL's own name after the handler's last look leaves the list naming another
// member's entity tag; decided again, the refresh answers 412 and the lock
// keeps its timeout.
func TestPostgres_CollectionLockRefreshRelyingOnTheMembersEntityTag(t *testing.T) {
	schema := newRequestBindingSchema(t)
	for _, d := range bindingDomains {
		t.Run(d.name, func(t *testing.T) {
			runRebindingRequests(t, schema, []rebindingRequest{{
				name: "LOCK refresh, member created under the URL's name", lock: d.collection, method: "LOCK", target: d.legacy,
				header: map[string]string{"If": `(<TOKEN> ["` + d.legacyETag + `"])`, "Timeout": "Second-99"},
				rebind: d.createExact, want: http.StatusPreconditionFailed, timeout: 3600,
			}})
		})
	}
}
