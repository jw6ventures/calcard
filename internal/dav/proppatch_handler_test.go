package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestProppatchRequiresAuth(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/1", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestProppatchCalendarUpdatesProperties(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Old Name"}, Editor: true},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: 1, Name: "Old Name"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:set>
    <D:prop>
      <D:displayname>New Name</D:displayname>
      <C:calendar-description>Test description</C:calendar-description>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/2", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "200 OK") {
		t.Errorf("expected success status in response, got %s", respBody)
	}
}

// A slug that names no calendar the user can reach is refused 404 before the
// body is read, as the privilege check before the body resolves the
// collection first.
func TestProppatchCalendarRejectsSlugPath(t *testing.T) {
	h := &DavServer{store: &store.Store{Calendars: &fakeCalendarRepo{}}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/work", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for an unresolved slug calendar path, got %d", rr.Code)
	}
}

func TestProppatchIgnoresParentCollectionLock(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:root": {
				Token:        "opaquelocktoken:root",
				ResourcePath: "/dav/addressbooks",
				UserID:       1,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: lockRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:displayname>Renamed Book</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected PROPPATCH to ignore parent collection lock and return 207, got %d: %s", rr.Code, rr.Body.String())
	}
	if got := bookRepo.books[5]; got.Label() != "Renamed Book" || got.Name != "Contacts" {
		t.Fatalf("expected PROPPATCH to set the display name and keep the name, got %q labelled %q", got.Name, got.Label())
	}
}

func TestProppatchAddressBookUpdatesProperties(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Old Name"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:displayname>Updated Name</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "200 OK") {
		t.Errorf("expected success status in response, got %s", respBody)
	}
}

// A display name is a label, not the name a book answers at, so two books may
// share one: a PROPPATCH giving book 6 the name book 5 answers at sets its
// display name and moves neither.
func TestProppatchAddressBookDisplayNameMayRepeatAnotherBooksName(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
			6: {ID: 6, UserID: 1, Name: "Work"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:displayname>contacts</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/6", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "200 OK") {
		t.Fatalf("expected the displayname PROPPATCH to succeed, got %s", rr.Body.String())
	}
	if work, contacts := bookRepo.books[6], bookRepo.books[5]; work.Name != "Work" || work.Label() != "contacts" || contacts.Name != "Contacts" {
		t.Fatalf("books = %#v, %#v; want Work labelled contacts and Contacts unchanged", work, contacts)
	}
}

func TestProppatchAddressBookProtectedPropertyIsAtomic(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:displayname>Renamed Contacts</D:displayname>
      <C:supported-address-data>
        <C:address-data-type content-type="text/vcard" version="4.0"/>
      </C:supported-address-data>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "403 Forbidden") {
		t.Fatalf("expected protected property failure in response, got %s", rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "200 OK") {
		t.Fatalf("expected atomic failure with no successful propstat, got %s", rr.Body.String())
	}
	if got := bookRepo.books[5].Name; got != "Contacts" {
		t.Fatalf("expected PROPPATCH to leave address book unchanged, got %q", got)
	}
}

func TestProppatchRejectsForbidden(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 2, Name: "Not Mine"}, Editor: false},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: 2, Name: "Not Mine"},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:">
  <D:set>
    <D:prop>
      <D:displayname>Hacked</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/2", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", rr.Code)
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "<D:need-privileges>") || !strings.Contains(respBody, "<D:write-properties/>") {
		t.Errorf("expected DAV:need-privileges for non-editor, got %s", respBody)
	}
}

func TestProppatchSharedCalendarWritePropertiesGrantPersistsChange(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	description := "Before"
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Shared", Description: &description},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-properties"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:set>
    <D:prop>
      <D:displayname>Renamed Shared</D:displayname>
      <C:calendar-description>Updated by delegate</C:calendar-description>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/5", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	updated, err := calRepo.GetByID(context.Background(), 5)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if updated == nil {
		t.Fatal("expected updated calendar")
	}
	if updated.Name != "Renamed Shared" {
		t.Fatalf("expected shared PROPPATCH to persist display name, got %#v", updated)
	}
	if updated.Description == nil || *updated.Description != "Updated by delegate" {
		t.Fatalf("expected shared PROPPATCH to persist description, got %#v", updated)
	}
}

func TestProppatchCalendarColorPersistsChange(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: user.ID, Name: "Work"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: &fakeACLRepo{}}}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:ical="http://apple.com/ns/ical/">
  <D:set>
    <D:prop>
      <ical:calendar-color>#22CC88FF</ical:calendar-color>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/5", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	updated, err := calRepo.GetByID(context.Background(), 5)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if updated == nil || updated.Color == nil || *updated.Color != "#22CC88FF" {
		t.Fatalf("expected PROPPATCH to persist color, got %#v", updated)
	}
	// RFC 4918 §5.2 and §8.3: PROPPATCH names the collection the slashless
	// Request-URI reached by its trailing-slash href.
	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/5/")
	resp.assertPropValue(t, qn(nsAppleICal, "calendar-color"), http.StatusOK, "")
	resp.assertPropstatNames(t, http.StatusOK, qn(nsAppleICal, "calendar-color"))
}

func TestProppatchCalendarColorRemoveClearsChange(t *testing.T) {
	user := &store.User{ID: 1}
	color := "#22CC8880"
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: user.ID, Name: "Work", Color: &color},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: &fakeACLRepo{}}}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:ical="http://apple.com/ns/ical/">
  <D:remove>
    <D:prop>
      <ical:calendar-color/>
    </D:prop>
  </D:remove>
</D:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/5", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	updated, err := calRepo.GetByID(context.Background(), 5)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if updated == nil || updated.Color != nil {
		t.Fatalf("expected PROPPATCH remove to clear color, got %#v", updated)
	}
	// RFC 4918 §5.2 and §8.3: PROPPATCH names the collection the slashless
	// Request-URI reached by its trailing-slash href.
	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/5/")
	resp.assertPropValue(t, qn(nsAppleICal, "calendar-color"), http.StatusOK, "")
	resp.assertPropstatNames(t, http.StatusOK, qn(nsAppleICal, "calendar-color"))
}
