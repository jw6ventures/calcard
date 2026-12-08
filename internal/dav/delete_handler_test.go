package dav

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestDeleteRemovesContactFromAddressBook(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	u := &store.User{ID: 1}
	req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", rr.Code)
	}
	if _, ok := contactRepo.contacts[contactRepo.key(5, "alice")]; ok {
		t.Fatal("contact should be deleted")
	}
}

func TestDeleteAddressBookContactPropagatesLookupErrors(t *testing.T) {
	user := &store.User{ID: 1}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}

	t.Run("positive delete succeeds", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("expected successful delete to return 204, got %d: %s", rr.Code, rr.Body.String())
		}
		if remaining, _ := contactRepo.GetByResourceName(req.Context(), 5, "alice"); remaining != nil {
			t.Fatalf("expected contact to be deleted, got %#v", remaining)
		}
	})

	t.Run("negative lookup errors return 500 and preserve state", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
			},
			getByResourceNameErr:    errors.New("lookup failed"),
			getByResourceNameErrKey: "5:alice",
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected lookup failure to return 500, got %d: %s", rr.Code, rr.Body.String())
		}
		contactRepo.getByResourceNameErr = nil
		if remaining, _ := contactRepo.GetByResourceName(req.Context(), 5, "alice"); remaining == nil {
			t.Fatal("expected contact lookup failure to leave the contact untouched")
		}
		if len(contactRepo.deleted) != 0 {
			t.Fatalf("expected delete to be skipped on lookup failure, got %#v", contactRepo.deleted)
		}
	})
}

func TestDeleteCalendarEventHonorsEditor(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 2, Name: "Work"}, Shared: true, Editor: false},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
	}}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:old": {CalendarID: 2, UID: "old"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/old.ics", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403 without editor, got %d", rr.Code)
	}

	calRepo.accessible[0].Editor = true
	aclRepo.entries = append(aclRepo.entries, store.ACLEntry{
		ResourcePath:  "/dav/calendars/2",
		PrincipalHref: "/dav/principals/1/",
		IsGrant:       true,
		Privilege:     "unbind",
	})
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", rr.Code)
	}
	if _, ok := eventRepo.events[eventRepo.key(2, "old")]; ok {
		t.Fatal("event should be deleted")
	}
}

func TestDeleteUnsupportedPath(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest(http.MethodDelete, "/dav/unknown", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported delete path, got %d", rr.Code)
	}
}

func TestDeleteRequiresUser(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/1/e.ics", nil)
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestDeleteCalendarNotFound(t *testing.T) {
	h := &DavServer{store: &store.Store{Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{}}, Events: &fakeEventRepo{}}}
	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/1/e.ics", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when calendar missing, got %d", rr.Code)
	}
}

func TestDeleteAddressBookNotFound(t *testing.T) {
	h := &DavServer{store: &store.Store{AddressBooks: &fakeAddressBookRepo{}, Contacts: &fakeContactRepo{}}}
	req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/9/alice.vcf", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestDeleteRejectsCanonicalResourceLockAcrossExtensionCase(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice"},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"tok-1": {Token: "tok-1", ResourcePath: "/dav/addressbooks/5/alice", UserID: 2, LockScope: "exclusive", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.VCF", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusLocked {
		t.Fatalf("expected canonical lock check to block DELETE with 423, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestDeleteContactRemovesDirectLockState(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
		},
	}
	lockToken := "opaquelocktoken:alice-delete"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			lockToken: {
				Token:        lockToken,
				ResourcePath: "/dav/addressbooks/5/alice",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	deleteReq := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
	deleteReq.Header.Set("If", "(<"+lockToken+">)")
	deleteReq = deleteReq.WithContext(auth.WithUser(deleteReq.Context(), user))
	deleteRR := httptest.NewRecorder()
	h.ServeHTTP(deleteRR, deleteReq)

	if deleteRR.Code != http.StatusNoContent {
		t.Fatalf("expected DELETE to succeed, got %d: %s", deleteRR.Code, deleteRR.Body.String())
	}

	putReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:replacement", "FN:Replacement Alice")))
	putReq = putReq.WithContext(auth.WithUser(putReq.Context(), user))
	putRR := httptest.NewRecorder()
	h.ServeHTTP(putRR, putReq)

	if putRR.Code != http.StatusCreated {
		t.Fatalf("expected deleted path to be reusable without stale lock token, got %d: %s", putRR.Code, putRR.Body.String())
	}
}

func TestDeleteContactRemovesResourceACLState(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

	deleteReq := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
	deleteReq = deleteReq.WithContext(auth.WithUser(deleteReq.Context(), owner))
	deleteRR := httptest.NewRecorder()
	h.ServeHTTP(deleteRR, deleteReq)

	if deleteRR.Code != http.StatusNoContent {
		t.Fatalf("expected DELETE to succeed, got %d: %s", deleteRR.Code, deleteRR.Body.String())
	}

	recreateReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:replacement", "FN:Replacement Alice")))
	recreateReq = recreateReq.WithContext(auth.WithUser(recreateReq.Context(), owner))
	recreateRR := httptest.NewRecorder()
	h.ServeHTTP(recreateRR, recreateReq)

	if recreateRR.Code != http.StatusCreated {
		t.Fatalf("expected owner to recreate deleted path, got %d: %s", recreateRR.Code, recreateRR.Body.String())
	}

	getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
	getReq = getReq.WithContext(auth.WithUser(getReq.Context(), delegate))
	getRR := httptest.NewRecorder()
	h.ServeHTTP(getRR, getReq)

	if getRR.Code != http.StatusNotFound {
		t.Fatalf("expected deleted ACL state to be cleared before recreation, got %d: %s", getRR.Code, getRR.Body.String())
	}
}

func TestDeleteWithIfMatchSuccess(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "current"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
	req.Header.Set("If-Match", `"current"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", rr.Code)
	}
}

func TestDeleteWithIfMatchFailure(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "current"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
	req.Header.Set("If-Match", `"wrong"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Errorf("expected 412, got %d", rr.Code)
	}
}

// A lock the request holds no token for is answered with 423 ahead of a failed
// If-Match, as it is for a contact and for a MOVE. With the lock's token
// submitted the lock no longer refuses, and the stale If-Match gets 412.
func TestDeleteEventAnswersAHeldLockBeforeAFailedIfMatch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		locks map[string]*store.Lock
		ifHdr string
		want  int
	}{
		{"lock and no token", map[string]*store.Lock{"opaquelocktoken:tok-1": {Token: "opaquelocktoken:tok-1", ResourcePath: "/dav/calendars/2/event", UserID: 1, LockScope: "exclusive", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)}}, "", http.StatusLocked},
		{"lock and its token", map[string]*store.Lock{"opaquelocktoken:tok-1": {Token: "opaquelocktoken:tok-1", ResourcePath: "/dav/calendars/2/event", UserID: 1, LockScope: "exclusive", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)}}, "(<opaquelocktoken:tok-1>)", http.StatusPreconditionFailed},
		{"no lock", nil, "", http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eventRepo := &fakeEventRepo{events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "ICAL", ETag: "current"},
			}}
			h := &DavServer{store: &store.Store{
				Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true}}},
				Events:    eventRepo,
				Locks:     &fakeLockRepo{locks: tc.locks},
			}}
			req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
			req.Header.Set("If-Match", `"wrong"`)
			if tc.ifHdr != "" {
				req.Header.Set("If", tc.ifHdr)
			}
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != tc.want {
				t.Fatalf("DELETE answered %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
			}
			if _, ok := eventRepo.events["2:event"]; !ok {
				t.Fatal("a refused DELETE removed the event")
			}
		})
	}
}

// RFC 9110 section 13.2.1: a member that is not there is 404 whatever the lock
// and the conditional header say.
func TestDeleteOfAMissingEventIsNotFoundUnderALockAndAnIfMatch(t *testing.T) {
	h := &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true}}},
		Events:    &fakeEventRepo{events: map[string]*store.Event{}},
		Locks: &fakeLockRepo{locks: map[string]*store.Lock{
			"tok-1": {Token: "tok-1", ResourcePath: "/dav/calendars/2", UserID: 2, LockScope: "exclusive", Depth: "infinity", ExpiresAt: time.Now().Add(time.Hour)},
		}},
	}}
	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/absent.ics", nil)
	req.Header.Set("If-Match", `"wrong"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("DELETE answered %d, want 404: %s", rr.Code, rr.Body.String())
	}
}

func TestDeleteEventWeakIfMatchPreconditionFails(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "current"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
	req.Header.Set("If-Match", `W/"current"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("DELETE event with weak If-Match = %d, want 412: %s", rr.Code, rr.Body.String())
	}
}

func TestDeleteContactWeakIfMatchPreconditionFails(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

	req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
	req.Header.Set("If-Match", `W/"etag-alice"`)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("DELETE contact with weak If-Match = %d, want 412: %s", rr.Code, rr.Body.String())
	}
}

func TestDeleteEventWithoutUnbindReturns403WithConsistentBody(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 2, Name: "Shared"}, Shared: true, Editor: false},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:existing": {CalendarID: 1, UID: "existing", RawICAL: "DATA", ETag: "e"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/1/", IsGrant: false, Privilege: "unbind"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/1/existing.ics", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Fatalf("DELETE without unbind = %d, want 403: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(strings.ToLower(rr.Body.String()), "not found") {
		t.Fatalf("403 response must not carry a not-found body: %s", rr.Body.String())
	}
	for _, want := range []string{"<D:need-privileges>", "<D:href>/dav/calendars/1</D:href>", "<D:unbind/>"} {
		if !strings.Contains(rr.Body.String(), want) {
			t.Errorf("DELETE privilege response missing %q: %s", want, rr.Body.String())
		}
	}
}
