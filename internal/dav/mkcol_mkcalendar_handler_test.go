package dav

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestMkcolCreatesAddressBook(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	u := &store.User{ID: 1}
	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/NewBook", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rr.Code)
	}
	if len(bookRepo.books) != 1 {
		t.Fatalf("expected book to be created, got %d", len(bookRepo.books))
	}
}

func TestMkcalendarCreatesCalendar(t *testing.T) {
	calRepo := &fakeCalendarRepo{}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	u := &store.User{ID: 1}
	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/NewCal", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rr.Code)
	}
	if len(calRepo.calendars) != 1 {
		t.Fatalf("expected calendar to be created, got %d", len(calRepo.calendars))
	}
}

func TestMkcalendarParsesChunkedRequestBody(t *testing.T) {
	calRepo := &fakeCalendarRepo{}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	u := &store.User{ID: 1}
	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:mkcalendar xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:set>
    <D:prop>
      <D:displayname>Chunked Cal</D:displayname>
    </D:prop>
  </D:set>
</C:mkcalendar>`

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/Chunked", strings.NewReader(body))
	req.ContentLength = -1
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rr.Code)
	}
	if len(calRepo.calendars) != 1 {
		t.Fatalf("expected calendar to be created, got %d", len(calRepo.calendars))
	}
}

func TestMkcalendarRejectsSlugNameCollisions(t *testing.T) {
	slug := "team"
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work", Slug: &slug}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/work", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 for name collision, got %d", rr.Code)
	}

	req = httptest.NewRequest("MKCALENDAR", "/dav/calendars/TEAM", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 for slug collision, got %d", rr.Code)
	}
}

func TestMkcalendarRequiresParentCollectionLockToken(t *testing.T) {
	calRepo := &fakeCalendarRepo{}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:root": {
				Token:        "opaquelocktoken:root",
				ResourcePath: "/dav/calendars",
				UserID:       1,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	st := &store.Store{Calendars: calRepo, Locks: lockRepo}
	st.CalendarState = &fakeCalendarStateCreator{calendars: calRepo, locks: lockRepo}
	h := &DavServer{store: st}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/NewCal", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusLocked {
		t.Fatalf("expected 423 without parent collection lock token, got %d: %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest("MKCALENDAR", "/dav/calendars/NewCal", nil)
	req.Header.Set("If", "</dav/calendars/> (<opaquelocktoken:root>)")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201 with parent collection lock token, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(calRepo.calendars) != 1 {
		t.Fatalf("expected calendar to be created once lock token was supplied, got %d", len(calRepo.calendars))
	}
}

func TestMkcalendarAnswersAStoreConflictAsResourceMustBeNull(t *testing.T) {
	calRepo := &fakeCalendarRepo{}
	st := &store.Store{Calendars: calRepo}
	st.CalendarState = &fakeCalendarStateCreator{calendars: calRepo, createErr: store.ErrConflict}
	h := &DavServer{store: st}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/NewCal", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "resource-must-be-null") {
		t.Fatalf("body lacks resource-must-be-null: %s", rr.Body.String())
	}
}

func TestMkcolValidatesPathAndName(t *testing.T) {
	h := &DavServer{}
	u := &store.User{ID: 1}
	req := httptest.NewRequest("MKCOL", "/dav/calendars/bad", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for an mkcol outside the address book home, got %d", rr.Code)
	}

	req = httptest.NewRequest("MKCOL", "/dav/addressbooks/", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for MKCOL on the address book home itself, got %d", rr.Code)
	}
}

// A Request-URI that cannot host a calendar collection fails the RFC 4791
// §5.3.1.1 location precondition; TestRFC4791_MkcalendarInvalidPath covers the
// error body and status split, so this case pins the slug rule CalCard adds on
// top of it.
func TestMkcalendarRejectsSlugUnsafeName(t *testing.T) {
	h := &DavServer{}
	u := &store.User{ID: 1}

	for _, path := range []string{"/dav/calendars/-leading-hyphen", "/dav/calendars/spaced%20name"} {
		req := httptest.NewRequest("MKCALENDAR", path, nil)
		req = req.WithContext(auth.WithUser(req.Context(), u))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		assertErrorConditions(t, rr, http.StatusForbidden, calQN("calendar-collection-location-ok"))
	}
}

func TestMkcolRequiresUser(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/Book", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestMkcalendarRequiresUser(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/Cal", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestMkcolRebindsPendingCollectionLocks(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/NewBook", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.ServeHTTP(lockRR, lockReq)

	if lockRR.Code != http.StatusCreated {
		t.Fatalf("expected LOCK to succeed with 201, got %d: %s", lockRR.Code, lockRR.Body.String())
	}
	token := strings.Trim(lockRR.Header().Get("Lock-Token"), "<>")
	if token == "" {
		t.Fatal("expected lock token to be returned")
	}

	createReq := httptest.NewRequest("MKCOL", "/dav/addressbooks/NewBook", nil)
	createReq.Header.Set("If", "(<"+token+">)")
	createReq = createReq.WithContext(auth.WithUser(createReq.Context(), user))
	createRR := httptest.NewRecorder()
	h.ServeHTTP(createRR, createReq)

	if createRR.Code != http.StatusCreated {
		t.Fatalf("expected MKCOL to succeed, got %d: %s", createRR.Code, createRR.Body.String())
	}
	if got := createRR.Header().Get("Location"); got != "/dav/addressbooks/1/" {
		t.Fatalf("expected MKCOL location to point at the created collection, got %q", got)
	}
	createdLock, err := lockRepo.GetByToken(context.Background(), token)
	if err != nil {
		t.Fatalf("GetByToken() error = %v", err)
	}
	if createdLock == nil || createdLock.ResourcePath != "/dav/addressbooks/1" {
		t.Fatalf("expected pending lock to be rebound to created collection, got %#v", createdLock)
	}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:set>
    <d:prop>
      <d:displayname>Renamed</d:displayname>
    </d:prop>
  </d:set>
</d:propertyupdate>`

	withoutTokenReq := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/1/", strings.NewReader(body))
	withoutTokenReq = withoutTokenReq.WithContext(auth.WithUser(withoutTokenReq.Context(), user))
	withoutTokenRR := httptest.NewRecorder()
	h.ServeHTTP(withoutTokenRR, withoutTokenReq)

	if withoutTokenRR.Code != http.StatusLocked {
		t.Fatalf("expected PROPPATCH without a lock token to be blocked after MKCOL, got %d: %s", withoutTokenRR.Code, withoutTokenRR.Body.String())
	}

	withTokenReq := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/1/", strings.NewReader(body))
	withTokenReq.Header.Set("If", "(<"+token+">)")
	withTokenReq = withTokenReq.WithContext(auth.WithUser(withTokenReq.Context(), user))
	withTokenRR := httptest.NewRecorder()
	h.ServeHTTP(withTokenRR, withTokenReq)

	if withTokenRR.Code != http.StatusMultiStatus {
		t.Fatalf("expected PROPPATCH with the lock token to succeed after MKCOL, got %d: %s", withTokenRR.Code, withTokenRR.Body.String())
	}
}

func TestMkcolAppliesExtendedBodyProperties(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:mkcol xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:set>
    <d:prop>
      <d:displayname>Renamed From Body</d:displayname>
      <card:addressbook-description>Personal contacts</card:addressbook-description>
    </d:prop>
  </d:set>
</d:mkcol>`
	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/tmp", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected MKCOL extended body to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("Location"); got != "/dav/addressbooks/1/" {
		t.Fatalf("expected Location for created address book, got %q", got)
	}
	book := bookRepo.books[1]
	if book == nil {
		t.Fatal("expected address book to be created")
	}
	if book.Name != "tmp" || book.Label() != "Renamed From Body" {
		t.Fatalf("expected the book named by its Request-URI segment and labelled by the body, got %q labelled %q", book.Name, book.Label())
	}
	if book.Description == nil || *book.Description != "Personal contacts" {
		t.Fatalf("expected address book description from body, got %#v", book.Description)
	}
}

func TestMkcolRejectsOversizedRequestBody(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/tmp", strings.NewReader(strings.Repeat("x", int(maxDAVBodyBytes)+1)))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected oversized MKCOL body to return 413, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(bookRepo.books) != 0 {
		t.Fatalf("expected oversized MKCOL to create no address book, got %#v", bookRepo.books)
	}
}

func TestMkcolReturnsInternalServerErrorWhenLockRebindFails(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{}
	lockRepo := &fakeLockRepo{
		locks:               map[string]*store.Lock{},
		moveResourcePathErr: errors.New("rebind failed"),
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/NewBook", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.ServeHTTP(lockRR, lockReq)
	token := strings.Trim(lockRR.Header().Get("Lock-Token"), "<>")

	createReq := httptest.NewRequest("MKCOL", "/dav/addressbooks/NewBook", nil)
	createReq.Header.Set("If", "(<"+token+">)")
	createReq = createReq.WithContext(auth.WithUser(createReq.Context(), user))
	createRR := httptest.NewRecorder()
	h.ServeHTTP(createRR, createReq)

	if createRR.Code != http.StatusInternalServerError {
		t.Fatalf("expected MKCOL lock rebind failure to return 500, got %d: %s", createRR.Code, createRR.Body.String())
	}
	if got := createRR.Header().Get("Location"); got != "" {
		t.Fatalf("expected MKCOL rebind failure to avoid Location header, got %q", got)
	}
	if len(bookRepo.books) != 0 {
		t.Fatalf("expected MKCOL rebind failure to roll back created address book, got %#v", bookRepo.books)
	}
}

func TestMkcalendarRebindsPendingCollectionLocks(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	calRepo := &fakeCalendarRepo{}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	st := &store.Store{Calendars: calRepo, Locks: lockRepo}
	st.CalendarState = &fakeCalendarStateCreator{calendars: calRepo, locks: lockRepo}
	h := &DavServer{store: st}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	lockReq := httptest.NewRequest("LOCK", "/dav/calendars/work", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.ServeHTTP(lockRR, lockReq)

	if lockRR.Code != http.StatusCreated {
		t.Fatalf("expected LOCK to succeed with 201, got %d: %s", lockRR.Code, lockRR.Body.String())
	}
	token := strings.Trim(lockRR.Header().Get("Lock-Token"), "<>")
	if token == "" {
		t.Fatal("expected lock token to be returned")
	}

	createReq := httptest.NewRequest("MKCALENDAR", "/dav/calendars/work", nil)
	createReq.Header.Set("If", "(<"+token+">)")
	createReq = createReq.WithContext(auth.WithUser(createReq.Context(), user))
	createRR := httptest.NewRecorder()
	h.ServeHTTP(createRR, createReq)

	if createRR.Code != http.StatusCreated {
		t.Fatalf("expected MKCALENDAR to succeed, got %d: %s", createRR.Code, createRR.Body.String())
	}
	if got := createRR.Header().Get("Location"); got != "/dav/calendars/1/" {
		t.Fatalf("expected MKCALENDAR location to point at the created collection, got %q", got)
	}
	createdLock, err := lockRepo.GetByToken(context.Background(), token)
	if err != nil {
		t.Fatalf("GetByToken() error = %v", err)
	}
	if createdLock == nil || createdLock.ResourcePath != "/dav/calendars/1" {
		t.Fatalf("expected pending lock to be rebound to created collection, got %#v", createdLock)
	}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:set>
    <d:prop>
      <d:displayname>Renamed</d:displayname>
    </d:prop>
  </d:set>
</d:propertyupdate>`

	withoutTokenReq := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", strings.NewReader(body))
	withoutTokenReq = withoutTokenReq.WithContext(auth.WithUser(withoutTokenReq.Context(), user))
	withoutTokenRR := httptest.NewRecorder()
	h.ServeHTTP(withoutTokenRR, withoutTokenReq)

	if withoutTokenRR.Code != http.StatusLocked {
		t.Fatalf("expected PROPPATCH without a lock token to be blocked after MKCALENDAR, got %d: %s", withoutTokenRR.Code, withoutTokenRR.Body.String())
	}

	withTokenReq := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", strings.NewReader(body))
	withTokenReq.Header.Set("If", "(<"+token+">)")
	withTokenReq = withTokenReq.WithContext(auth.WithUser(withTokenReq.Context(), user))
	withTokenRR := httptest.NewRecorder()
	h.ServeHTTP(withTokenRR, withTokenReq)

	if withTokenRR.Code != http.StatusMultiStatus {
		t.Fatalf("expected PROPPATCH with the lock token to succeed after MKCALENDAR, got %d: %s", withTokenRR.Code, withTokenRR.Body.String())
	}
}

func TestMkcalendarRechecksLocksInsideAtomicCreation(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	calRepo := &fakeCalendarRepo{}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	stateCreator := &fakeCalendarStateCreator{calendars: calRepo, locks: lockRepo}
	stateCreator.beforeCreate = func() {
		lockRepo.locks["opaquelocktoken:concurrent"] = &store.Lock{
			Token:        "opaquelocktoken:concurrent",
			ResourcePath: pendingCollectionPath("/dav/calendars", user.ID, "work"),
			UserID:       user.ID,
			LockScope:    "exclusive",
			LockType:     "write",
			Depth:        "0",
			ExpiresAt:    time.Now().Add(time.Hour),
		}
	}
	st := &store.Store{Calendars: calRepo, Locks: lockRepo, CalendarState: stateCreator}
	h := &DavServer{store: st}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/work", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusLocked {
		t.Fatalf("MKCALENDAR racing with LOCK = %d, want 423; body: %s", rr.Code, rr.Body.String())
	}
	if len(calRepo.calendars) != 0 {
		t.Fatalf("MKCALENDAR racing with LOCK created calendars: %#v", calRepo.calendars)
	}
	lock := lockRepo.locks["opaquelocktoken:concurrent"]
	if lock == nil || lock.ResourcePath != pendingCollectionPath("/dav/calendars", user.ID, "work") {
		t.Fatalf("concurrent lock was moved or lost: %#v", lock)
	}
}

func TestMkcalendarRejectsInvalidBodyAndDoesNotCreate(t *testing.T) {
	calRepo := &fakeCalendarRepo{}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/work", strings.NewReader(`<d:mkcalendar xmlns:d="DAV:"><d:set>`))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected MKCALENDAR to reject invalid body, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(calRepo.calendars) != 0 {
		t.Fatalf("expected invalid MKCALENDAR body to create no calendar, got %#v", calRepo.calendars)
	}
}

func TestMkcalendarRejectsOversizedRequestBody(t *testing.T) {
	calRepo := &fakeCalendarRepo{}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/work", strings.NewReader(strings.Repeat("x", int(maxDAVBodyBytes)+1)))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected oversized MKCALENDAR body to return 413, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(calRepo.calendars) != 0 {
		t.Fatalf("expected oversized MKCALENDAR to create no calendar, got %#v", calRepo.calendars)
	}
}

func TestMkcalendarReturnsInternalServerErrorWhenLockRebindFails(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	calRepo := &fakeCalendarRepo{}
	lockRepo := &fakeLockRepo{
		locks:               map[string]*store.Lock{},
		moveResourcePathErr: errors.New("rebind failed"),
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	lockReq := httptest.NewRequest("LOCK", "/dav/calendars/work", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.ServeHTTP(lockRR, lockReq)
	token := strings.Trim(lockRR.Header().Get("Lock-Token"), "<>")

	createReq := httptest.NewRequest("MKCALENDAR", "/dav/calendars/work", nil)
	createReq.Header.Set("If", "(<"+token+">)")
	createReq = createReq.WithContext(auth.WithUser(createReq.Context(), user))
	createRR := httptest.NewRecorder()
	h.ServeHTTP(createRR, createReq)

	if createRR.Code != http.StatusInternalServerError {
		t.Fatalf("expected MKCALENDAR lock rebind failure to return 500, got %d: %s", createRR.Code, createRR.Body.String())
	}
	if got := createRR.Header().Get("Location"); got != "" {
		t.Fatalf("expected MKCALENDAR rebind failure to avoid Location header, got %q", got)
	}
	if len(calRepo.calendars) != 0 {
		t.Fatalf("expected MKCALENDAR rebind failure to roll back created calendar, got %#v", calRepo.calendars)
	}
}

// A numeric DAV:displayname is only a label: the book is named by its
// Request-URI's segment, so the by-ID namespace never gets a named book.
func TestMkcolKeepsANumericDisplayNameOutOfTheByIDNamespace(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:mkcol xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:set>
    <d:prop>
      <d:displayname>123</d:displayname>
    </d:prop>
  </d:set>
</d:mkcol>`
	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/tmp", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("MKCOL = %d, want 201: %s", rr.Code, rr.Body.String())
	}
	if book := bookRepo.books[1]; book == nil || book.Name != "tmp" || book.Label() != "123" {
		t.Fatalf("books = %#v, want tmp labelled 123", bookRepo.books)
	}
}

func TestMkcolRejectsInvalidExtendedBodyAndDoesNotCreate(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/tmp", strings.NewReader(`<d:mkcol xmlns:d="DAV:"><d:set>`))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected MKCOL to reject invalid extended body, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(bookRepo.books) != 0 {
		t.Fatalf("expected no address book to be created, got %#v", bookRepo.books)
	}
}

func TestMkcolRejectsDuplicateAddressBookName(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/contacts", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusConflict {
		t.Fatalf("expected duplicate MKCOL to return 409, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestMkcolIgnoresAnotherUsersPendingLockForSameCollectionName(t *testing.T) {
	lockRepo := &fakeLockRepo{}
	bookRepo := &fakeAddressBookRepo{}
	h := &DavServer{store: &store.Store{Locks: lockRepo, AddressBooks: bookRepo}}
	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/Shared", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), &store.User{ID: 1, PrimaryEmail: "owner1@example.com"}))
	lockRR := httptest.NewRecorder()
	h.ServeHTTP(lockRR, lockReq)
	if lockRR.Code != http.StatusCreated {
		t.Fatalf("expected initial LOCK to succeed, got %d: %s", lockRR.Code, lockRR.Body.String())
	}

	mkcolReq := httptest.NewRequest("MKCOL", "/dav/addressbooks/Shared", nil)
	mkcolReq = mkcolReq.WithContext(auth.WithUser(mkcolReq.Context(), &store.User{ID: 2, PrimaryEmail: "owner2@example.com"}))
	mkcolRR := httptest.NewRecorder()
	h.ServeHTTP(mkcolRR, mkcolReq)

	if mkcolRR.Code != http.StatusCreated {
		t.Fatalf("expected MKCOL for another user to ignore the foreign pending lock, got %d: %s", mkcolRR.Code, mkcolRR.Body.String())
	}
	books, err := bookRepo.ListByUser(context.Background(), 2)
	if err != nil {
		t.Fatalf("ListByUser() error = %v", err)
	}
	if len(books) != 1 || books[0].Name != "Shared" {
		t.Fatalf("expected second user to get an independent Shared address book, got %#v", books)
	}
}

func TestMkcalendarIgnoresAnotherUsersPendingLockForSameCollectionName(t *testing.T) {
	lockRepo := &fakeLockRepo{}
	calRepo := &fakeCalendarRepo{}
	st := &store.Store{Locks: lockRepo, Calendars: calRepo}
	st.CalendarState = &fakeCalendarStateCreator{calendars: calRepo, locks: lockRepo}
	h := &DavServer{store: st}
	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	lockReq := httptest.NewRequest("LOCK", "/dav/calendars/Shared", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), &store.User{ID: 1, PrimaryEmail: "owner1@example.com"}))
	lockRR := httptest.NewRecorder()
	h.ServeHTTP(lockRR, lockReq)
	if lockRR.Code != http.StatusCreated {
		t.Fatalf("expected initial LOCK to succeed, got %d: %s", lockRR.Code, lockRR.Body.String())
	}

	mkcalendarReq := httptest.NewRequest("MKCALENDAR", "/dav/calendars/Shared", nil)
	mkcalendarReq = mkcalendarReq.WithContext(auth.WithUser(mkcalendarReq.Context(), &store.User{ID: 2, PrimaryEmail: "owner2@example.com"}))
	mkcalendarRR := httptest.NewRecorder()
	h.ServeHTTP(mkcalendarRR, mkcalendarReq)

	if mkcalendarRR.Code != http.StatusCreated {
		t.Fatalf("expected MKCALENDAR for another user to ignore the foreign pending lock, got %d: %s", mkcalendarRR.Code, mkcalendarRR.Body.String())
	}
	calendars, err := calRepo.ListByUser(context.Background(), 2)
	if err != nil {
		t.Fatalf("ListByUser() error = %v", err)
	}
	if len(calendars) != 1 || calendars[0].Name != "Shared" {
		t.Fatalf("expected second user to get an independent Shared calendar, got %#v", calendars)
	}
}

// A MKCALENDAR whose Request-URI two accessible calendars bind equally
// strongly cannot resolve to one collection: the client can remove the
// ambiguity and resubmit, so it is the 409 every other method answers for
// that segment, not a server failure.
func TestMkcalendarOnAnAmbiguousSegmentIsAConflict(t *testing.T) {
	h, user := segmentResolutionServer()
	h.store.Locks = &fakeLockRepo{locks: map[string]*store.Lock{}}
	rr := serveDirectAs(h, user, "MKCALENDAR", "/dav/calendars/team", "", "")
	if rr.Code != http.StatusConflict {
		t.Fatalf("MKCALENDAR /dav/calendars/team = %d, want 409: %s", rr.Code, rr.Body.String())
	}
}
