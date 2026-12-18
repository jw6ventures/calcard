package dav

import (
	"context"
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

// changedAfterLockRead counts the request's reads of the locks and runs
// change once, right after the read numbered at: a concurrent request
// committing between the handler's checks of a lock and the store's
// transaction acting on it.
type changedAfterLockRead struct {
	store.LockRepository
	reads  int
	at     int
	change func()
}

func (r *changedAfterLockRead) GetByToken(ctx context.Context, token string) (*store.Lock, error) {
	lock, err := r.LockRepository.GetByToken(ctx, token)
	r.read()
	return lock, err
}

func (r *changedAfterLockRead) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	locks, err := r.LockRepository.ListByResources(ctx, paths)
	r.read()
	return locks, err
}

func (r *changedAfterLockRead) read() {
	r.reads++
	if r.change != nil && r.reads == r.at {
		change := r.change
		r.change = nil
		change()
	}
}

// lockChangeFixture is a user with calendars A and B and an hour-long
// exclusive lock of the user's on member x of A, served by a handler over
// PostgreSQL.
type lockChangeFixture struct {
	h          *DavServer
	db         *store.Store
	pool       *sql.DB
	user       *store.User
	token      string
	root, xURL string
	movedRoot  string
}

func newLockChangeFixture(t *testing.T) *lockChangeFixture {
	t.Helper()
	var pool *sql.DB
	database := openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
		var err error
		pool, err = sql.Open("postgres", dsn)
		return pool, err
	})
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "lock-owner", "lock-owner@example.test", "Lock Owner", "Test")
	if err != nil {
		t.Fatal(err)
	}
	var calendars [2]*store.Calendar
	for i, name := range []string{"A", "B"} {
		if calendars[i], err = database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	f := &lockChangeFixture{
		db: database, pool: pool, user: user,
		token:     "opaquelocktoken:lock-change",
		root:      objectStatePath(calendarCollectionResourcePath(calendars[0].ID), "x"),
		movedRoot: objectStatePath(calendarCollectionResourcePath(calendars[1].ID), "x"),
		xURL:      fmt.Sprintf("/dav/calendars/%d/x.ics", calendars[0].ID),
	}
	if _, err := database.Locks.Create(ctx, store.Lock{
		Token: f.token, ResourcePath: f.root, UserID: user.ID, LockScope: "exclusive", LockType: "write",
		Depth: "0", TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	f.h = NewDavServer(Options{Store: database})
	return f
}

// sendChangedAfterLastRead sends a request on a fresh fixture once to count
// its lock reads, then on another with change run right after the last of
// them, once the handler has checked the lock and before the store acts on
// it, and returns that fixture and its response.
func sendChangedAfterLastRead(t *testing.T, method string, header func(token string) map[string]string, change func(*lockChangeFixture)) (*lockChangeFixture, *httptest.ResponseRecorder) {
	t.Helper()
	f := newLockChangeFixture(t)
	counter := &changedAfterLockRead{LockRepository: f.db.Locks}
	f.db.Locks = counter
	if rr := f.send(method, header(f.token)); rr.Code >= http.StatusMultipleChoices {
		t.Fatalf("uncontended %s = %d: %s", method, rr.Code, rr.Body.String())
	}

	f = newLockChangeFixture(t)
	f.db.Locks = &changedAfterLockRead{LockRepository: f.db.Locks, at: counter.reads, change: func() { change(f) }}
	return f, f.send(method, header(f.token))
}

func (f *lockChangeFixture) send(method string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, f.xURL, nil)
	for key, value := range header {
		req.Header.Set(key, value)
	}
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), f.user)))
	return rr
}

func (f *lockChangeFixture) lock(t *testing.T) *store.Lock {
	t.Helper()
	var lock store.Lock
	err := f.pool.QueryRowContext(t.Context(), `SELECT resource_path, timeout_seconds, expires_at FROM locks WHERE token=$1`, f.token).
		Scan(&lock.ResourcePath, &lock.TimeoutSeconds, &lock.ExpiresAt)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return &lock
}

// An UNLOCK or LOCK refresh is authorized against the lock's root as the
// handler found it. A MOVE taking the lock to another resource before the
// store acts on it leaves the Request-URI outside the lock's scope: the
// request is decided again, and refused as for a token naming no lock
// covering the Request-URI (RFC 4918 §9.11.1 409, §9.10.6 412), rather than
// removing or refreshing the lock where it now is. The refresh's If header
// holds through a list that submits no lock token, so no token the store
// checks catches the move.
func TestPostgres_UnlockAndRefreshRefuseALockMovedOffTheRequestURI(t *testing.T) {
	for _, tc := range []struct {
		method string
		header func(token string) map[string]string
		want   int
	}{
		{method: "UNLOCK", header: unlockHeader, want: http.StatusConflict},
		{method: "LOCK", header: func(token string) map[string]string {
			return map[string]string{"If": "(Not <opaquelocktoken:never>) (<" + token + ">)", "Timeout": "Second-99"}
		}, want: http.StatusPreconditionFailed},
	} {
		t.Run(tc.method, func(t *testing.T) {
			f, rr := sendChangedAfterLastRead(t, tc.method, tc.header, func(f *lockChangeFixture) {
				if _, err := f.pool.ExecContext(t.Context(), `UPDATE locks SET resource_path=$1 WHERE token=$2`, f.movedRoot, f.token); err != nil {
					t.Fatal(err)
				}
			})
			if rr.Code != tc.want {
				t.Fatalf("%s through the lock's old root = %d, want %d: %s", tc.method, rr.Code, tc.want, rr.Body.String())
			}
			if lock := f.lock(t); lock == nil || lock.ResourcePath != f.movedRoot || lock.TimeoutSeconds != 3600 || !lock.ExpiresAt.After(time.Now()) {
				t.Fatalf("lock = %#v, want it active on %s with its timeout", lock, f.movedRoot)
			}
		})
	}
}

func unlockHeader(token string) map[string]string {
	return map[string]string{"Lock-Token": "<" + token + ">"}
}

// An UNLOCK of a lock that expires after the handler found it removes no
// lock: the token names none by then, which RFC 4918 §9.11.1 answers 409.
func TestPostgres_UnlockOfALockExpiredAfterItWasFoundAnswers409(t *testing.T) {
	_, rr := sendChangedAfterLastRead(t, "UNLOCK", unlockHeader, func(f *lockChangeFixture) {
		if _, err := f.pool.ExecContext(t.Context(), `UPDATE locks SET expires_at = clock_timestamp() - interval '1 millisecond' WHERE token=$1`, f.token); err != nil {
			t.Fatal(err)
		}
	})
	if rr.Code != http.StatusConflict {
		t.Fatalf("UNLOCK of an expired lock = %d, want 409: %s", rr.Code, rr.Body.String())
	}
}

// The reviewer's scenario against PostgreSQL: /dav/calendars/<id>/x.txt
// resolves to the legacy member x, and a PUT creates x.txt while the LOCK's
// body uploads. The LOCK is refused with 409 and locks neither member.
func TestPostgres_LockRefusesAMemberBoundToItsURLWhileTheBodyUploads(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "lock-upload", "lock-upload@example.test", "Lock Upload", "Test")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Upload"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "legacy-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("legacy-x")), ETag: "x-etag"}); err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	target := fmt.Sprintf("/dav/calendars/%d/x.txt", cal.ID)
	createExact := func() {
		put := newCalendarPutRequest(fmt.Sprintf("/dav/calendars/%d/x.txt.ics", cal.ID), strings.NewReader(buildCalendarObject(buildVEvent("exact-x"))))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, put.WithContext(auth.WithUser(put.Context(), user)))
		if rr.Code != http.StatusCreated {
			t.Fatalf("PUT x.txt = %d: %s", rr.Code, rr.Body.String())
		}
	}
	req := httptest.NewRequest("LOCK", target, &uploadHookBody{Reader: strings.NewReader(sharedWriteLockBody), hook: createExact})
	req.Header.Set("Depth", "0")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	if rr.Code != http.StatusConflict {
		t.Fatalf("LOCK %s = %d, want 409: %s", target, rr.Code, rr.Body.String())
	}
	for _, member := range []string{"x", "x.txt"} {
		locks, err := database.Locks.ListByResource(ctx, objectStatePath(calendarCollectionResourcePath(cal.ID), member))
		if err != nil {
			t.Fatal(err)
		}
		if len(locks) != 0 {
			t.Fatalf("locks on %s = %#v, want none", member, locks)
		}
	}
}

// A refresh, through /dav/calendars/<id>/x.txt, of a depth-infinity lock on
// the calendar relies on the calendar the URL names: a PUT creating x.txt,
// within the lock, while the refresh's empty body uploads takes the URL from
// the legacy member x and leaves it in the lock's scope, and the lock is
// refreshed.
func TestPostgres_LockRefreshOfALockScopedFromItsCollectionIgnoresAMemberBoundWhileTheBodyUploads(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "lock-upload-scope", "lock-upload-scope@example.test", "Lock Upload Scope", "Test")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Upload"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "legacy-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("legacy-x")), ETag: "x-etag"}); err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	serve := func(req *http.Request) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
		return rr
	}
	lockReq := httptest.NewRequest("LOCK", fmt.Sprintf("/dav/calendars/%d/", cal.ID), strings.NewReader(sharedWriteLockBody))
	lockReq.Header.Set("Depth", depthInfinity)
	lockReq.Header.Set("Timeout", "Second-60")
	locked := serve(lockReq)
	if locked.Code != http.StatusOK {
		t.Fatalf("LOCK calendar = %d: %s", locked.Code, locked.Body.String())
	}
	token := strings.Trim(locked.Header().Get("Lock-Token"), "<>")
	createExact := func() {
		put := newCalendarPutRequest(fmt.Sprintf("/dav/calendars/%d/x.txt.ics", cal.ID), strings.NewReader(buildCalendarObject(buildVEvent("exact-x"))))
		put.Header.Set("If", "(<"+token+">)")
		if rr := serve(put); rr.Code != http.StatusCreated {
			t.Fatalf("PUT x.txt = %d: %s", rr.Code, rr.Body.String())
		}
	}
	target := fmt.Sprintf("/dav/calendars/%d/x.txt", cal.ID)
	req := httptest.NewRequest("LOCK", target, &uploadHookBody{Reader: strings.NewReader(""), hook: createExact})
	req.Header.Set("If", "(<"+token+">)")
	req.Header.Set("Timeout", "Second-600")
	if rr := serve(req); rr.Code != http.StatusOK {
		t.Fatalf("LOCK refresh %s = %d, want 200: %s", target, rr.Code, rr.Body.String())
	}
	lock, err := database.Locks.GetByToken(ctx, token)
	if err != nil {
		t.Fatal(err)
	}
	if lock == nil || lock.TimeoutSeconds != 600 {
		t.Fatalf("lock = %#v, want it refreshed with a 600s timeout", lock)
	}
}
