package dav

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestPutCreatesCalendarEventWhenEditor(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", UpdatedAt: now}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	u := &store.User{ID: 1}

	validIcal := buildCalendarObject(buildVEvent("new"))
	req := newCalendarPutRequest("/dav/calendars/2/new.ics", strings.NewReader(validIcal))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("ETag") == "" {
		t.Fatal("expected ETag header")
	}
	if _, ok := eventRepo.events[eventRepo.key(2, "new")]; !ok {
		t.Fatal("event not stored via Upsert")
	}
}

func TestPutRejectsCalendarWriteWithoutEditor(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 2, Name: "Work"}, Shared: true, Editor: false},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}, ACLEntries: aclRepo}}
	u := &store.User{ID: 1}

	req := newCalendarPutRequest("/dav/calendars/2/new.ics", strings.NewReader(buildCalendarObject(buildVEvent("new"))))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", rr.Code)
	}
}

func TestPutCreatesContact(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	u := &store.User{ID: 1}

	validVCard := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n"
	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(validVCard))
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("ETag") == "" {
		t.Fatal("expected ETag header")
	}
	if _, ok := contactRepo.contacts[contactRepo.key(5, "alice")]; !ok {
		t.Fatal("contact not stored via Upsert")
	}
}

func TestPutUpdatesExistingEventReturnsNoContent(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "old"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	newIcal := buildCalendarObject(buildVEvent("event", "SUMMARY:Updated"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(newIcal))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestPutUnsupportedPath(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest(http.MethodPut, "/dav/unknown", strings.NewReader("data"))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported put path, got %d", rr.Code)
	}
}

func TestPutTooLarge(t *testing.T) {
	h := &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: {ID: 1, UserID: 1, Name: "Home"}}},
		Events:    &fakeEventRepo{},
	}}
	req := newCalendarPutRequest("/dav/calendars/1/e.ics", nil)
	req.ContentLength = maxDAVBodyBytes + 1
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-resource-size"))
}

func TestPutRequiresUser(t *testing.T) {
	h := &DavServer{}
	req := newCalendarPutRequest("/dav/calendars/1/e.ics", strings.NewReader("data"))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestPutAddressBookNotFound(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}
	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/9/alice.vcf", strings.NewReader("VCARD"))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing address book, got %d", rr.Code)
	}
}

func TestPutCalendarNotFound(t *testing.T) {
	calRepo := &fakeCalendarRepo{accessible: []store.CalendarAccess{}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	req := newCalendarPutRequest("/dav/calendars/9/e.ics", strings.NewReader("ICAL"))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestPutReadErrorReturnsBadRequest(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	req := newCalendarPutRequest("/dav/calendars/1/e.ics", io.NopCloser(errReader{}))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on read error, got %d", rr.Code)
	}
}

func TestPutUpdatesExistingContactReturnsNoContent(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	newVCard := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice Updated\r\nEMAIL:alice@example.com\r\nEND:VCARD\r\n"
	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(newVCard))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestPutAddressBookMapsUpsertConflictsToCardDAVConflict(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := racedContactServer(&racedContactWriter{holder: &store.Contact{AddressBookID: 5, UID: "alice", ResourceName: "holder"}})

	req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusConflict {
		t.Fatalf("expected CardDAV PUT conflict to return 409, got %d: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "no-uid-conflict") {
		t.Fatalf("expected CardDAV PUT conflict body to contain no-uid-conflict, got %s", rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "/dav/addressbooks/5/holder.vcf") {
		t.Fatalf("expected no-uid-conflict to name the contact holding the UID, got %s", rr.Body.String())
	}
}

func TestPutAddressBookPreservesInternalErrorsFromUpsert(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{upsertErr: errors.New("db unavailable")}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: &fakeLockRepo{}}}

	req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected unexpected upsert error to return 500, got %d: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "no-uid-conflict") {
		t.Fatalf("did not expect generic upsert failures to be reported as CardDAV conflicts, got %s", rr.Body.String())
	}
}

func TestPutAddressBookUIDConflictEscapesHref(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}

	type uidConflictBody struct {
		Conflict struct {
			Href string `xml:"href"`
		} `xml:"no-uid-conflict"`
	}

	run := func(t *testing.T, resourceName string) string {
		t.Helper()
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				fmt.Sprintf("5:%s", "existing"): {
					AddressBookID: 5,
					UID:           "existing",
					ResourceName:  resourceName,
					RawVCard:      buildVCard("3.0", "UID:existing", "FN:Existing"),
					ETag:          "etag-existing",
				},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
		req := newAddressBookPutRequest("/dav/addressbooks/5/"+resourceName+".vcf", strings.NewReader(buildVCard("3.0", "UID:new", "FN:New")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusConflict {
			t.Fatalf("expected UID conflict PUT to return 409, got %d: %s", rr.Code, rr.Body.String())
		}
		var payload uidConflictBody
		if err := xml.Unmarshal(rr.Body.Bytes(), &payload); err != nil {
			t.Fatalf("expected UID conflict body to be valid XML, got parse error %v: %s", err, rr.Body.String())
		}
		return payload.Conflict.Href
	}

	t.Run("positive_plain_href_remains_valid_xml", func(t *testing.T) {
		if href := run(t, "conflict"); href != "/dav/addressbooks/5/conflict.vcf" {
			t.Fatalf("unexpected href %q", href)
		}
	})

	t.Run("negative_special_characters_are_escaped", func(t *testing.T) {
		if href := run(t, "conflict&name"); href != "/dav/addressbooks/5/conflict&name.vcf" {
			t.Fatalf("unexpected escaped href %q", href)
		}
	})
}

func TestPutReturnsInternalServerErrorWhenLockLookupFails(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	lockRepo := &fakeLockRepo{listByResourcesErr: errors.New("lock lookup failed")}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: lockRepo}}

	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
	req.Header.Set("Content-Type", "text/vcard")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected lock lookup failure to return 500, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestContactPutFailsClosedOnLookupErrors(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	tests := []struct {
		name    string
		failure string
		repo    func() *fakeContactRepo
	}{
		{
			name:    "put",
			failure: "PUT lookup failure",
			repo: func() *fakeContactRepo {
				return &fakeContactRepo{
					contacts:             map[string]*store.Contact{},
					getByResourceNameErr: errors.New("resource lookup failed"),
				}
			},
		},
		{
			name:    "put uid lookup",
			failure: "PUT UID lookup failure",
			repo: func() *fakeContactRepo {
				return &fakeContactRepo{
					contacts:       map[string]*store.Contact{},
					getByUIDErr:    errors.New("uid lookup failed"),
					getByUIDErrKey: "5:alice",
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			contactRepo := tc.repo()
			h := &DavServer{store: &store.Store{AddressBooks: twoAddressBooks("Contacts", "Archive", time.Time{}), Contacts: contactRepo}}

			rr := putVCardAs(h, user, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice Example"), nil)

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("expected %s to return 500, got %d: %s", tc.failure, rr.Code, rr.Body.String())
			}
			if len(contactRepo.contacts) != 0 {
				t.Fatalf("expected %s to avoid writes, got %#v", tc.failure, contactRepo.contacts)
			}
		})
	}
}

func TestPutWithIfMatchSuccess(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "OLD", ETag: "old-etag"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	icalData := buildCalendarObject(buildVEvent("event"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
	req.Header.Set("If-Match", `"old-etag"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", rr.Code)
	}
}

func TestPutCalendarObjectUsesCollectionWriteFallbackDespiteUnrelatedObjectACL(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 2, UserID: owner.ID, Name: "Work"}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: owner.ID, Name: "Work"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {
				CalendarID:   2,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Original\r\nDTSTART:20240601T100000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "old-etag",
			},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		Events:    eventRepo,
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
			{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read-acl"},
		}},
	}}

	body := buildCalendarObject(buildVEvent("event", "SUMMARY:Updated", "DTSTART:20240601T100000Z"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(body))
	req.Header.Set("If-Match", `"old-etag"`)
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected PUT to succeed via collection ACL fallback, got %d: %s", rr.Code, rr.Body.String())
	}
	updated := eventRepo.events["2:event"]
	if updated == nil || !strings.Contains(updated.RawICAL, "SUMMARY:Updated") {
		t.Fatalf("expected event update to succeed, got %#v", updated)
	}
}

func TestPutWithIfMatchFailure(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "OLD", ETag: "old-etag"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	icalData := buildCalendarObject(buildVEvent("event"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
	req.Header.Set("If-Match", `"wrong-etag"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Errorf("expected 412, got %d", rr.Code)
	}
}

func TestPutWithIfNoneMatchStar(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	icalData := buildCalendarObject(buildVEvent("new"))
	req := newCalendarPutRequest("/dav/calendars/2/new.ics", strings.NewReader(icalData))
	req.Header.Set("If-None-Match", "*")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("expected 201, got %d", rr.Code)
	}
}

func TestPutWithIfNoneMatchStarFailsIfExists(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "OLD", ETag: "old"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	icalData := buildCalendarObject(buildVEvent("event"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
	req.Header.Set("If-None-Match", "*")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Errorf("expected 412, got %d", rr.Code)
	}
}

func TestPutRejectsInvalidICalendar(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}

	tests := []struct {
		name string
		data string
	}{
		{"missing BEGIN:VCALENDAR", "BEGIN:VEVENT\r\nEND:VEVENT\r\n"},
		{"missing END:VCALENDAR", "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nEND:VEVENT\r\n"},
		{"no component", "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n"},
		{"unbalanced tags", "BEGIN:VCALENDAR\r\nBEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(tt.data))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
		})
	}
}

func TestPutAcceptsValidICalendar(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}

	validData := buildCalendarObject(buildVEvent("test", "DTSTART:20240601T100000Z"))
	req := newCalendarPutRequest("/dav/calendars/2/test.ics", strings.NewReader(validData))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("expected 201 for valid iCalendar, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestAnalyzeICalendarAcceptsVEVENT(t *testing.T) {
	data := "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	if _, err := analyzeICalendar(data); err != nil {
		t.Fatalf("expected valid iCalendar, got error: %v", err)
	}
}

func TestPutRejectsInvalidVCard(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}

	invalidData := "NOT A VCARD"
	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(invalidData))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid vCard, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "valid-address-data") {
		t.Errorf("expected CardDAV valid-address-data precondition error, got %s", rr.Body.String())
	}
}

func TestPutAcceptsValidVCard(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}

	validData := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n"
	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(validData))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("expected 201 for valid vCard, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestParseICalDateTime(t *testing.T) {
	tests := []struct {
		input    string
		wantErr  bool
		wantYear int
	}{
		{"20240601T100000Z", false, 2024},
		{"20240601T100000", false, 2024},
		{"2024-06-01T10:00:00Z", false, 2024},
		{"2024-06-01T10:00:00", false, 2024},
		{"invalid", true, 0},
		{"", true, 0},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result, err := ical.ParseDateTime(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Errorf("expected error for %q", tt.input)
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error for %q: %v", tt.input, err)
				}
				if result.Year() != tt.wantYear {
					t.Errorf("expected year %d, got %d", tt.wantYear, result.Year())
				}
			}
		})
	}
}

func TestCheckConditionalETagHandling(t *testing.T) {
	tests := []struct {
		name        string
		ifMatch     string
		ifNoneMatch string
		etag        string
		exists      bool
		want        bool
	}{
		{name: "if-match star with existing resource", ifMatch: "*", etag: "abc", exists: true, want: true},
		{name: "if-match star without resource", ifMatch: "*", exists: false, want: false},
		{name: "if-match list with match", ifMatch: `"other", "abc"`, etag: "abc", exists: true, want: true},
		{name: "if-match list without match", ifMatch: `"other", "third"`, etag: "abc", exists: true, want: false},
		{name: "if-match weak validator", ifMatch: `W/"abc"`, etag: "abc", exists: true, want: false},
		{name: "if-match list with only weak match", ifMatch: `"other", W/"abc"`, etag: "abc", exists: true, want: false},
		{name: "if-match list with weak and strong match", ifMatch: `W/"abc", "abc"`, etag: "abc", exists: true, want: true},
		{name: "if-none-match star with existing resource", ifNoneMatch: "*", etag: "abc", exists: true, want: false},
		{name: "if-none-match star without resource", ifNoneMatch: "*", exists: false, want: true},
		{name: "if-none-match list with match", ifNoneMatch: `"x", "abc"`, etag: "abc", exists: true, want: false},
		{name: "if-none-match weak validator with match", ifNoneMatch: `W/"abc"`, etag: "abc", exists: true, want: false},
		{name: "if-none-match list without match", ifNoneMatch: `"x"`, etag: "abc", exists: true, want: true},
		{name: "if-none-match unquoted weak validator with match", ifNoneMatch: `W/abc`, etag: "abc", exists: true, want: false},
		{name: "if-match unquoted weak validator", ifMatch: `W/abc`, etag: "abc", exists: true, want: false},
		{name: "if-match match ahead of unterminated tag", ifMatch: `"abc", "unterminated`, etag: "abc", exists: true, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/dav/calendars/1/x.ics", nil)
			if tc.ifMatch != "" {
				req.Header.Set("If-Match", tc.ifMatch)
			}
			if tc.ifNoneMatch != "" {
				req.Header.Set("If-None-Match", tc.ifNoneMatch)
			}
			if got := checkConditional(req, tc.etag, tc.exists); got != tc.want {
				t.Fatalf("checkConditional(If-Match=%q, If-None-Match=%q, etag=%q, exists=%t) = %t, want %t",
					tc.ifMatch, tc.ifNoneMatch, tc.etag, tc.exists, got, tc.want)
			}
		})
	}
}

func TestPutWithIfMatchStarUpdatesExistingEvent(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:existing": {CalendarID: 1, UID: "existing", RawICAL: "OLD", ETag: "old-etag"},
		},
	}
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		Events:    eventRepo,
		Users:     &aclReportUserRepo{users: map[int64]store.User{user.ID: *user}},
	}}

	icalData := buildCalendarObject(buildVEvent("existing"))
	req := newCalendarPutRequest("/dav/calendars/1/existing.ics", strings.NewReader(icalData))
	req.Header.Set("If-Match", "*")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("PUT with If-Match: * against existing resource = %d, want 204: %s", rr.Code, rr.Body.String())
	}
}

func TestPutEventWeakIfMatchPreconditionFails(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "OLD", ETag: "old-etag"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	icalData := buildCalendarObject(buildVEvent("event"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
	req.Header.Set("If-Match", `W/"old-etag"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("PUT event with weak If-Match = %d, want 412: %s", rr.Code, rr.Body.String())
	}
}

func TestPutContactWeakIfMatchPreconditionFails(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

	newVCard := buildVCard("3.0", "UID:alice", "FN:Alice Updated")
	req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(newVCard))
	req.Header.Set("If-Match", `W/"etag-alice"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("PUT contact with weak If-Match = %d, want 412: %s", rr.Code, rr.Body.String())
	}
}

func TestPutEventUnidentifiedStoreConflictDoesNotReturnMalformedNoUIDConflict(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{upsertErr: store.ErrConflict}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("new-event"))
	req := newCalendarPutRequest("/dav/calendars/1/new-event.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("PUT with unidentified store conflict = %d, want 500: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "no-uid-conflict") {
		t.Fatalf("PUT emitted no-uid-conflict without its required DAV:href: %s", rr.Body.String())
	}
}

func TestCalendarPutReauthorizesWhenResourceExistenceChanges(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	existing := &store.Event{
		ID: 10, CalendarID: 2, UID: "event", ResourceName: "event",
		RawICAL: "OLD", ETag: "old-etag",
	}
	newServer := func(eventRepo *fakeEventRepo, privilege string) *DavServer {
		return &DavServer{store: &store.Store{
			Calendars: &fakeCalendarRepo{
				accessibleByUser: map[int64][]store.CalendarAccess{
					owner.ID: {{Calendar: store.Calendar{ID: 2, UserID: owner.ID, Name: "Work"}, Editor: true}},
				},
				calendars: map[int64]*store.Calendar{
					2: {ID: 2, UserID: owner.ID, Name: "Work"},
				},
			},
			Events: eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: privilege},
			}},
		}}
	}
	body := buildCalendarObject(buildVEvent("event", "DTSTART:20240601T100000Z", "SUMMARY:New"))

	t.Run("create authorization cannot become update authorization", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events:                 map[string]*store.Event{"2:event": existing},
			resourceLookupSequence: []*store.Event{nil, existing, existing},
		}
		h := newServer(eventRepo, "bind")
		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("PUT after target appeared = %d, want 403: %s", rr.Code, rr.Body.String())
		}
		if eventRepo.upsertCalls != 0 {
			t.Fatalf("PUT updated the appeared resource %d times without write-content", eventRepo.upsertCalls)
		}
	})

	t.Run("update authorization cannot become create authorization", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events:                 map[string]*store.Event{"2:event": existing},
			resourceLookupSequence: []*store.Event{existing, nil, nil},
			uidLookupSequence:      []*store.Event{nil},
		}
		h := newServer(eventRepo, "write-content")
		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("PUT after target disappeared = %d, want 403: %s", rr.Code, rr.Body.String())
		}
		if eventRepo.upsertCalls != 0 {
			t.Fatalf("PUT recreated the disappeared resource %d times without bind", eventRepo.upsertCalls)
		}
	})
}

// A PUT reads the target resource twice and no more: once in the handler, to
// choose between the DAV:bind and DAV:write-content privilege, and once inside
// the store's write decision. The second read is not a redundant lookup — on
// PostgreSQL it happens inside the write transaction, under the advisory locks
// that make the UID and identity checks hold through to the write.
func TestPutEventFetchesResourceTwice(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("new-event"))
	req := newCalendarPutRequest("/dav/calendars/1/new-event.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT = %d, want 201: %s", rr.Code, rr.Body.String())
	}
	if eventRepo.resourceLookupCount != 2 {
		t.Fatalf("PUT performed %d GetByResourceName lookups, want 2", eventRepo.resourceLookupCount)
	}
}
