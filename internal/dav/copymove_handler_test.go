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

func TestCalendarCopyAndMoveToSameDestinationAreNoOps(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-event"},
				},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

			req := httptest.NewRequest(method, "/dav/calendars/2/event.ics", nil)
			req.Header.Set("Destination", "https://example.com/dav/calendars/2/event.ics")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusNoContent {
				t.Fatalf("expected same-resource %s to return 204, got %d", method, rr.Code)
			}
			event, _ := eventRepo.GetByResourceName(req.Context(), 2, "event")
			if event == nil {
				t.Fatalf("expected same-resource %s to preserve the source event", method)
			}
		})
	}
}

func TestCopyMoveRejectBirthdayCalendarEndpointsExplicitly(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: validCalendarObject("event"), ETag: "etag-event"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	for _, method := range []string{"COPY", "MOVE"} {
		for _, tc := range []struct {
			name        string
			source      string
			destination string
		}{
			{name: "source", source: "/dav/calendars/-1/birthday-contact@calcard.ics", destination: "/dav/calendars/2/birthday.ics"},
			{name: "destination", source: "/dav/calendars/2/event.ics", destination: "/dav/calendars/-1/event.ics"},
		} {
			t.Run(method+"/birthday_"+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(method, tc.source, nil)
				req.Header.Set("Destination", "https://example.com"+tc.destination)
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				if method == "COPY" {
					h.Copy(rr, req)
				} else {
					h.Move(rr, req)
				}

				if rr.Code != http.StatusForbidden {
					t.Fatalf("expected explicit 403 for birthday %s, got %d: %s", tc.name, rr.Code, rr.Body.String())
				}
			})
		}
	}
}

func TestContactCopyAndMoveToSameDestinationAreNoOps(t *testing.T) {
	user := &store.User{ID: 1}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
				},
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/5/alice.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusNoContent {
				t.Fatalf("expected same-resource %s to return 204, got %d", method, rr.Code)
			}
			contact, _ := contactRepo.GetByResourceName(req.Context(), 5, "alice")
			if contact == nil {
				t.Fatalf("expected same-resource %s to preserve the source contact", method)
			}
		})
	}
}

func TestCopyAndMoveOverwriteFailurePreservesExistingDestination(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
			{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Archive"}, Editor: true},
		},
	}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
			6: {ID: 6, UserID: 1, Name: "Archive"},
		},
	}

	t.Run("calendar copy", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
				"3:event": {CalendarID: 3, UID: "event", ResourceName: "copied", RawICAL: buildCalendarObject(buildVEvent("event", "SUMMARY:Old")), ETag: "etag-dest"},
			},
			copyErr: errors.New("copy failed"),
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

		req := httptest.NewRequest("COPY", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/copied.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		if got, _ := eventRepo.GetByResourceName(req.Context(), 3, "copied"); got == nil || got.ETag != "etag-dest" {
			t.Fatalf("expected existing destination event to be preserved, got %#v", got)
		}
		if len(eventRepo.deleted) != 0 {
			t.Fatalf("expected no eager destination delete, got %#v", eventRepo.deleted)
		}
	})

	t.Run("calendar move", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
				"3:event": {CalendarID: 3, UID: "event", ResourceName: "moved", RawICAL: buildCalendarObject(buildVEvent("event", "SUMMARY:Old")), ETag: "etag-dest"},
			},
			moveErr: errors.New("move failed"),
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

		req := httptest.NewRequest("MOVE", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/moved.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		if got, _ := eventRepo.GetByResourceName(req.Context(), 3, "moved"); got == nil || got.ETag != "etag-dest" {
			t.Fatalf("expected existing destination event to be preserved, got %#v", got)
		}
		if len(eventRepo.deleted) != 0 {
			t.Fatalf("expected no eager destination delete, got %#v", eventRepo.deleted)
		}
	})

	t.Run("contact copy", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
				"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: "copied", RawVCard: buildVCard("3.0", "UID:alice", "FN:Old Alice"), ETag: "etag-dest"},
			},
			copyErr: errors.New("copy failed"),
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		if got, _ := contactRepo.GetByResourceName(req.Context(), 6, "copied"); got == nil || got.ETag != "etag-dest" {
			t.Fatalf("expected existing destination contact to be preserved, got %#v", got)
		}
		if len(contactRepo.deleted) != 0 {
			t.Fatalf("expected no eager destination delete, got %#v", contactRepo.deleted)
		}
	})

	t.Run("contact move", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
				"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: "moved", RawVCard: buildVCard("3.0", "UID:alice", "FN:Old Alice"), ETag: "etag-dest"},
			},
			moveErr: errors.New("move failed"),
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/moved.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		if got, _ := contactRepo.GetByResourceName(req.Context(), 6, "moved"); got == nil || got.ETag != "etag-dest" {
			t.Fatalf("expected existing destination contact to be preserved, got %#v", got)
		}
		if len(contactRepo.deleted) != 0 {
			t.Fatalf("expected no eager destination delete, got %#v", contactRepo.deleted)
		}
	})
}

func TestCalendarMoveUsesExplicitAtomicBackend(t *testing.T) {
	user := &store.User{ID: 1}

	t.Run("calendar move rebinding succeeds", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{
			accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
				{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Archive"}, Editor: true},
			},
		}
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest("MOVE", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/moved.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
		}
		if moved, _ := eventRepo.GetByResourceName(req.Context(), 3, "moved"); moved == nil {
			t.Fatal("expected destination event after successful move")
		}
		if src, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); src != nil {
			t.Fatalf("expected source event to be removed after move, got %#v", src)
		}
	})

	t.Run("calendar move surfaces atomic backend failure", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{
			accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
				{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Archive"}, Editor: true},
			},
		}
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event", "SUMMARY:Source")), ETag: "etag-source"},
			},
			moveErr: errors.New("atomic transfer failed"),
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			},
			moveResourcePathErr: errors.New("acl move failed"),
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest("MOVE", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/moved.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d: %s", rr.Code, rr.Body.String())
		}
		if source, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); source == nil {
			t.Fatal("atomic backend failure mutated the source")
		}
	})

	t.Run("contact move rebinding succeeds", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
				6: {ID: 6, UserID: 1, Name: "Archive"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/moved.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
		}
		if moved, _ := contactRepo.GetByResourceName(req.Context(), 6, "moved"); moved == nil {
			t.Fatal("expected destination contact after successful move")
		}
		if src, _ := contactRepo.GetByResourceName(req.Context(), 5, "alice"); src != nil {
			t.Fatalf("expected source contact to be removed after move, got %#v", src)
		}
		if entries, _ := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/6/moved"); len(entries) != 1 {
			t.Fatalf("expected ACL entry to move to destination, got %#v", entries)
		}
		if entries, _ := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/5/alice"); len(entries) != 0 {
			t.Fatalf("expected source ACL entry to be cleared, got %#v", entries)
		}
	})

	t.Run("contact move surfaces ACL rebind failure", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
				6: {ID: 6, UserID: 1, Name: "Archive"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			},
			moveResourcePathErr: errors.New("acl move failed"),
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/moved.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d: %s", rr.Code, rr.Body.String())
		}
		if entries, _ := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/6/moved"); len(entries) != 0 {
			t.Fatalf("expected no destination ACL entry after failed rebind, got %#v", entries)
		}
	})
}

func TestMoveCalendarEventDoesNotRequireSourceReadPrivilege(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: delegate.ID, Name: "Destination"},
			9: {ID: 9, UserID: owner.ID, Name: "Shared"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"9:secret": {
				CalendarID:   9,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      buildCalendarObject(buildVEvent("secret")),
				ETag:         "etag-secret",
			},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
		{ResourcePath: "/dav/calendars/9/secret", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo, ACLEntries: aclRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/9/secret.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.Move(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("MOVE status = %d, want 201 without source read privilege: %s", rr.Code, rr.Body.String())
	}
	if source, _ := eventRepo.GetByResourceName(req.Context(), 9, "secret"); source != nil {
		t.Fatalf("MOVE retained source: %#v", source)
	}
	if destination, _ := eventRepo.GetByResourceName(req.Context(), 2, "copied"); destination == nil || destination.UID != "secret" {
		t.Fatalf("MOVE destination = %#v", destination)
	}
}

func TestCopyGeneratesFreshETagsOnRepeatedOverwrite(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
			{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Archive"}, Editor: true},
		},
	}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
			6: {ID: 6, UserID: 1, Name: "Archive"},
		},
	}

	t.Run("calendar", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
				"3:event": {CalendarID: 3, UID: "event", ResourceName: "copied", RawICAL: buildCalendarObject(buildVEvent("event", "SUMMARY:Old")), ETag: "etag-dest"},
			},
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo}}

		req1 := httptest.NewRequest("COPY", "/dav/calendars/2/event.ics", nil)
		req1.Header.Set("Destination", "https://example.com/dav/calendars/3/copied.ics")
		req1 = req1.WithContext(auth.WithUser(req1.Context(), user))
		rr1 := httptest.NewRecorder()
		h.Copy(rr1, req1)

		req2 := httptest.NewRequest("COPY", "/dav/calendars/2/event.ics", nil)
		req2.Header.Set("Destination", "https://example.com/dav/calendars/3/copied.ics")
		req2 = req2.WithContext(auth.WithUser(req2.Context(), user))
		rr2 := httptest.NewRecorder()
		h.Copy(rr2, req2)

		if rr1.Code != http.StatusNoContent || rr2.Code != http.StatusNoContent {
			t.Fatalf("expected repeated calendar COPY overwrite to return 204, got %d and %d", rr1.Code, rr2.Code)
		}
		etag1 := strings.Trim(rr1.Header().Get("ETag"), "\"")
		etag2 := strings.Trim(rr2.Header().Get("ETag"), "\"")
		if etag1 == "" || etag2 == "" {
			t.Fatalf("expected COPY responses to include ETags, got %q and %q", etag1, etag2)
		}
		if etag1 == etag2 {
			t.Fatalf("expected repeated calendar COPY overwrite to generate a fresh ETag, got %q twice", etag1)
		}
	})

	t.Run("contact", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-source"},
				"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: "copied", RawVCard: buildVCard("3.0", "UID:alice", "FN:Old Alice"), ETag: "etag-dest"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req1 := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
		req1.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
		req1 = req1.WithContext(auth.WithUser(req1.Context(), user))
		rr1 := httptest.NewRecorder()
		h.Copy(rr1, req1)

		req2 := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
		req2.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
		req2 = req2.WithContext(auth.WithUser(req2.Context(), user))
		rr2 := httptest.NewRecorder()
		h.Copy(rr2, req2)

		if rr1.Code != http.StatusNoContent || rr2.Code != http.StatusNoContent {
			t.Fatalf("expected repeated contact COPY overwrite to return 204, got %d and %d", rr1.Code, rr2.Code)
		}
		etag1 := strings.Trim(rr1.Header().Get("ETag"), "\"")
		etag2 := strings.Trim(rr2.Header().Get("ETag"), "\"")
		if etag1 == "" || etag2 == "" {
			t.Fatalf("expected COPY responses to include ETags, got %q and %q", etag1, etag2)
		}
		if etag1 == etag2 {
			t.Fatalf("expected repeated contact COPY overwrite to generate a fresh ETag, got %q twice", etag1)
		}
	})
}

func TestCalendarCopyAndMoveFailClosedOnDestinationLookupErrors(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
			{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Archive"}, Editor: true},
		},
	}

	t.Run("positive copy succeeds when destination lookups succeed", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
			},
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo}}

		req := httptest.NewRequest("COPY", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/copied.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected successful copy to return 201, got %d: %s", rr.Code, rr.Body.String())
		}
		if copied, _ := eventRepo.GetByResourceName(req.Context(), 3, "copied"); copied == nil {
			t.Fatal("expected destination event to be created")
		}
	})

	t.Run("negative copy returns 500 on destination resource lookup error", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-source"},
				"3:event": {CalendarID: 3, UID: "event", ResourceName: "copied", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Old\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-dest"},
			},
			getByResourceNameErr: errors.New("resource lookup failed"),
			getByResourceNameKey: "3:copied",
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

		req := httptest.NewRequest("COPY", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/copied.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected destination lookup failure to return 500, got %d: %s", rr.Code, rr.Body.String())
		}
		eventRepo.getByResourceNameErr = nil
		if dest, _ := eventRepo.GetByResourceName(req.Context(), 3, "copied"); dest == nil || dest.ETag != "etag-dest" {
			t.Fatalf("expected destination event to remain unchanged, got %#v", dest)
		}
		if src, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); src == nil {
			t.Fatal("expected source event to remain after failed copy")
		}
	})

	t.Run("negative move returns 500 on destination UID lookup error", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-source"},
				"3:event": {CalendarID: 3, UID: "event", ResourceName: "moved", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Old\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-dest"},
			},
			getByUIDErr:    errors.New("uid lookup failed"),
			getByUIDErrKey: "3:event",
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

		req := httptest.NewRequest("MOVE", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/3/moved.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected destination UID lookup failure to return 500, got %d: %s", rr.Code, rr.Body.String())
		}
		eventRepo.getByUIDErr = nil
		if dest, _ := eventRepo.GetByResourceName(req.Context(), 3, "moved"); dest == nil || dest.ETag != "etag-dest" {
			t.Fatalf("expected destination event to remain unchanged, got %#v", dest)
		}
		if src, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); src == nil {
			t.Fatal("expected source event to remain after failed move")
		}
	})
}

func TestCopyWithinSameCollectionRejectsRebindingSameUID(t *testing.T) {
	user := &store.User{ID: 1}

	t.Run("calendar", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{
			accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
			},
		}
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "original", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-source"},
			},
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

		req := httptest.NewRequest("COPY", "/dav/calendars/2/original.ics", nil)
		req.Header.Set("Destination", "https://example.com/dav/calendars/2/renamed.ics")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusConflict {
			t.Fatalf("expected same-calendar COPY rebinding to fail with 409, got %d: %s", rr.Code, rr.Body.String())
		}
		source, _ := eventRepo.GetByResourceName(req.Context(), 2, "original")
		if source == nil || source.UID != "event" {
			t.Fatalf("expected source event to remain bound to original href, got %#v", source)
		}
		dest, _ := eventRepo.GetByResourceName(req.Context(), 2, "renamed")
		if dest != nil {
			t.Fatalf("expected destination href to remain absent, got %#v", dest)
		}
		events, _ := eventRepo.ListForCalendar(req.Context(), 2)
		if len(events) != 1 {
			t.Fatalf("expected same-calendar COPY rejection to leave one event, got %#v", events)
		}
	})

	t.Run("contact", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "original", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/original.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/5/renamed.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusConflict {
			t.Fatalf("expected same-address-book COPY rebinding to fail with 409, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "no-uid-conflict") {
			t.Fatalf("expected CardDAV no-uid-conflict response, got %s", rr.Body.String())
		}
		source, _ := contactRepo.GetByResourceName(req.Context(), 5, "original")
		if source == nil || source.UID != "alice" {
			t.Fatalf("expected source contact to remain bound to original href, got %#v", source)
		}
		dest, _ := contactRepo.GetByResourceName(req.Context(), 5, "renamed")
		if dest != nil {
			t.Fatalf("expected destination href to remain absent, got %#v", dest)
		}
		contacts, _ := contactRepo.ListForBook(req.Context(), 5)
		if len(contacts) != 1 {
			t.Fatalf("expected same-address-book COPY rejection to leave one contact, got %#v", contacts)
		}
	})
}

func TestCalendarCopyAndMoveRejectDestinationUIDConflict(t *testing.T) {
	user := &store.User{ID: 1}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Source"}, Editor: true},
					{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Destination"}, Editor: true},
				},
			}
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"2:event": {CalendarID: 2, UID: "event", ResourceName: "original", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-source"},
					"3:event": {CalendarID: 3, UID: "event", ResourceName: "existing", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-dest"},
				},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

			req := httptest.NewRequest(method, "/dav/calendars/2/original.ics", nil)
			req.Header.Set("Destination", "https://example.com/dav/calendars/3/renamed.ics")
			req.Header.Set("Overwrite", "F")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusConflict {
				t.Fatalf("expected %s with destination UID conflict to return 409, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "no-uid-conflict") {
				t.Fatalf("expected %s conflict body to contain no-uid-conflict, got %s", method, rr.Body.String())
			}
			dest, _ := eventRepo.GetByResourceName(req.Context(), 3, "existing")
			if dest == nil || dest.UID != "event" {
				t.Fatalf("expected %s to preserve the existing destination event, got %#v", method, dest)
			}
			renamed, _ := eventRepo.GetByResourceName(req.Context(), 3, "renamed")
			if renamed != nil {
				t.Fatalf("expected %s to leave the requested destination href absent, got %#v", method, renamed)
			}
			source, _ := eventRepo.GetByResourceName(req.Context(), 2, "original")
			if source == nil || source.UID != "event" {
				t.Fatalf("expected %s to preserve the source event, got %#v", method, source)
			}
		})
	}
}

func TestMoveCalendarEventOverwriteWithinSameCalendarReplacesDestination(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:source":      {CalendarID: 2, UID: "source", ResourceName: "original", RawICAL: buildCalendarObject(buildVEvent("source", "SUMMARY:Source")), ETag: "etag-source"},
			"2:destination": {CalendarID: 2, UID: "destination", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("destination", "SUMMARY:Destination")), ETag: "etag-dest"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/2/original.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/renamed.ics")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Move(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE within same calendar to return 204, got %d: %s", rr.Code, rr.Body.String())
	}
	source, _ := eventRepo.GetByResourceName(req.Context(), 2, "original")
	if source != nil {
		t.Fatalf("expected old source href to be removed, got %#v", source)
	}
	moved, _ := eventRepo.GetByResourceName(req.Context(), 2, "renamed")
	if moved == nil || moved.UID != "source" {
		t.Fatalf("expected destination href to point at moved source event, got %#v", moved)
	}
	replaced, _ := eventRepo.GetByUID(req.Context(), 2, "destination")
	if replaced != nil {
		t.Fatalf("expected overwritten destination event to be removed, got %#v", replaced)
	}
	events, _ := eventRepo.ListForCalendar(req.Context(), 2)
	if len(events) != 1 {
		t.Fatalf("expected overwrite MOVE to leave one event in the calendar, got %#v", events)
	}
}

func TestMoveCalendarEventOverwriteClearsDestinationTombstone(t *testing.T) {
	user := &store.User{ID: 1}
	deletedRepo := &fakeDeletedResourceRepo{}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:source":      {CalendarID: 2, UID: "source", ResourceName: "original", RawICAL: buildCalendarObject(buildVEvent("source", "SUMMARY:Source")), ETag: "etag-source"},
			"2:destination": {CalendarID: 2, UID: "destination", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("destination", "SUMMARY:Destination")), ETag: "etag-dest"},
		},
		overwriteMoveDeletedRepo: deletedRepo,
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo, DeletedResources: deletedRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/2/original.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/renamed.ics")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Move(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE within same calendar to return 204, got %d: %s", rr.Code, rr.Body.String())
	}
	tombstones := deletedRepo.collectionTombstones("event", 2)
	for _, tombstone := range tombstones {
		if tombstone.ResourceName == "renamed" {
			t.Fatalf("expected overwrite MOVE to clear destination tombstone, got %#v", tombstones)
		}
	}
}

func TestCalendarCopyRequiresReadAccessToSource(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 9, UserID: owner.ID, Name: "Private"}, Editor: true},
			},
			attacker.ID: {
				{Calendar: store.Calendar{ID: 2, UserID: attacker.ID, Name: "Mine"}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
			9: {ID: 9, UserID: owner.ID, Name: "Private"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"9:secret": {
				CalendarID:   9,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:secret\r\nSUMMARY:Top Secret\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-secret",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest("COPY", "/dav/calendars/9/secret.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
	req = req.WithContext(auth.WithUser(req.Context(), attacker))
	rr := httptest.NewRecorder()
	h.Copy(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected unauthorized source COPY to return 404, got %d: %s", rr.Code, rr.Body.String())
	}
	if copied, _ := eventRepo.GetByResourceName(req.Context(), 2, "copied"); copied != nil {
		t.Fatalf("expected COPY to leave destination untouched, got %#v", copied)
	}
}

func TestCalendarMoveRejectsUnauthorizedSourceBeforeEventLookup(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 9, UserID: owner.ID, Name: "Private"}, Editor: true},
			},
			attacker.ID: {
				{Calendar: store.Calendar{ID: 2, UserID: attacker.ID, Name: "Mine"}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
			9: {ID: 9, UserID: owner.ID, Name: "Private"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"9:secret": {
				CalendarID:   9,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:secret\r\nSUMMARY:Top Secret\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-secret",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/9/secret.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
	req = req.WithContext(auth.WithUser(req.Context(), attacker))
	rr := httptest.NewRecorder()
	h.Move(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected unauthorized source MOVE to return 404, got %d: %s", rr.Code, rr.Body.String())
	}
	if eventRepo.resourceLookupCount != 0 {
		t.Fatalf("expected MOVE to reject unauthorized source before loading the event, got %d lookups", eventRepo.resourceLookupCount)
	}
}

func TestContactCopyAndMoveRejectUnauthorizedSourceBeforeContactLookup(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
			9: {ID: 9, UserID: owner.ID, Name: "Private"},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"9:secret": {
						AddressBookID: 9,
						UID:           "secret",
						ResourceName:  "secret",
						RawVCard:      buildVCard("3.0", "UID:secret", "FN:Top Secret"),
						ETag:          "etag-secret",
					},
				},
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

			req := httptest.NewRequest(method, "/dav/addressbooks/9/secret.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/2/copied.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), attacker))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusNotFound {
				t.Fatalf("expected unauthorized source %s to return 404, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if contactRepo.resourceLookupCount != 0 {
				t.Fatalf("expected %s to reject unauthorized source before loading the contact, got %d lookups", method, contactRepo.resourceLookupCount)
			}
		})
	}
}

func TestCopyDoesNotRequireSourceLockTokenAndPreservesDestinationLock(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source"},
			6: {ID: 6, UserID: user.ID, Name: "Destination"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:src": {
				Token:        "opaquelocktoken:src",
				ResourcePath: "/dav/addressbooks/5/alice",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
			"opaquelocktoken:dest": {
				Token:        "opaquelocktoken:dest",
				ResourcePath: "/dav/addressbooks/6/copied",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	req := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
	req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
	req.Header.Set("If", `</dav/addressbooks/6/copied.vcf> (<opaquelocktoken:dest>)`)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Copy(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected COPY with tagged lock tokens to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	if copied, _ := contactRepo.GetByResourceName(req.Context(), 6, "copied"); copied == nil {
		t.Fatal("expected destination contact to be created")
	}
	for _, token := range []string{"opaquelocktoken:src", "opaquelocktoken:dest"} {
		if lock, _ := lockRepo.GetByToken(req.Context(), token); lock == nil {
			t.Fatalf("COPY removed lock %q", token)
		}
	}
}

func TestAddressBookCopyAndMoveOverwriteReplaceDifferentUIDDestination(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			bookRepo := &fakeAddressBookRepo{
				books: map[int64]*store.AddressBook{
					5: {ID: 5, UserID: user.ID, Name: "Source", UpdatedAt: now},
					6: {ID: 6, UserID: user.ID, Name: "Destination", UpdatedAt: now},
				},
			}
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
					"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
				},
			}
			lockRepo := &fakeLockRepo{}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusNoContent {
				t.Fatalf("expected overwrite %s to return 204, got %d: %s", method, rr.Code, rr.Body.String())
			}
			dest, _ := contactRepo.GetByResourceName(req.Context(), 6, "renamed")
			if dest == nil || dest.UID != "alice" {
				t.Fatalf("expected overwrite %s to replace the destination binding, got %#v", method, dest)
			}
			if stale, _ := contactRepo.GetByUID(req.Context(), 6, "bob"); stale != nil {
				t.Fatalf("expected overwrite %s to remove the previous destination resource, got %#v", method, stale)
			}
			src, _ := contactRepo.GetByUID(req.Context(), 5, "alice")
			if method == "COPY" && src == nil {
				t.Fatal("expected COPY to preserve the source resource")
			}
			if method == "MOVE" && src != nil {
				t.Fatalf("expected MOVE to remove the source resource, got %#v", src)
			}
		})
	}
}

func TestMoveContactOverwriteClearsDestinationTombstone(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()
	deletedRepo := &fakeDeletedResourceRepo{}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts", UpdatedAt: now},
			6: {ID: 6, UserID: user.ID, Name: "Archive", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
			"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
		},
		overwriteMoveDeletedRepo: deletedRepo,
	}
	contactRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, DeletedResources: deletedRepo}}

	req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Move(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE to return 204, got %d: %s", rr.Code, rr.Body.String())
	}
	tombstones := deletedRepo.collectionTombstones("contact", 6)
	for _, tombstone := range tombstones {
		if tombstone.ResourceName == "renamed" {
			t.Fatalf("expected overwrite MOVE to clear destination tombstone, got %#v", tombstones)
		}
	}
}

func TestAddressBookCopyAndMoveOverwriteDifferentUIDDestinationRequiresRebindingPrivileges(t *testing.T) {
	now := store.Now()

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			bookRepo := &fakeAddressBookRepo{
				books: map[int64]*store.AddressBook{
					5: {ID: 5, UserID: 1, Name: "Source", UpdatedAt: now},
					6: {ID: 6, UserID: 1, Name: "Destination", UpdatedAt: now},
				},
			}
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
					"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
				},
			}
			aclEntries := []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
				{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-properties"},
				{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/6", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
				{ResourcePath: "/dav/addressbooks/6", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "unbind"},
			}
			if method == "MOVE" {
				aclEntries = append(aclEntries, store.ACLEntry{
					ResourcePath:  "/dav/addressbooks/5",
					PrincipalHref: "/dav/principals/2/",
					IsGrant:       true,
					Privilege:     "unbind",
				})
			}
			h := &DavServer{store: &store.Store{
				AddressBooks: bookRepo,
				Contacts:     contactRepo,
				Locks:        &fakeLockRepo{},
				ACLEntries:   &fakeACLRepo{entries: aclEntries},
			}}
			user := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}

			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusForbidden {
				t.Fatalf("expected overwrite %s without rebinding privileges to be rejected, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "need-privileges") {
				t.Fatalf("expected overwrite %s rejection to identify missing privileges, got %s", method, rr.Body.String())
			}
			wantHref, wantPrivilege := "/dav/addressbooks/6", "unbind"
			for _, want := range []string{"<D:href>" + wantHref + "</D:href>", "<D:" + wantPrivilege + "/>"} {
				if !strings.Contains(rr.Body.String(), want) {
					t.Errorf("overwrite %s rejection missing %q: %s", method, want, rr.Body.String())
				}
			}
			dest, _ := contactRepo.GetByResourceName(req.Context(), 6, "renamed")
			if dest == nil || dest.UID != "bob" {
				t.Fatalf("expected %s to preserve the existing destination resource, got %#v", method, dest)
			}
			src, _ := contactRepo.GetByUID(req.Context(), 5, "alice")
			if src == nil {
				t.Fatalf("expected %s to preserve the source resource on forbidden overwrite", method)
			}
		})
	}
}

func TestCalendarCopyAndMoveOverwriteDifferentUIDDestinationRequiresRebindingPrivileges(t *testing.T) {
	now := store.Now()

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				calendars: map[int64]*store.Calendar{
					5: {ID: 5, UserID: 1, Name: "Source", UpdatedAt: now},
					6: {ID: 6, UserID: 1, Name: "Destination", UpdatedAt: now},
				},
			}
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"5:alice": {
						CalendarID:   5,
						UID:          "alice",
						ResourceName: "alice",
						RawICAL:      buildCalendarObject(buildVEvent("alice", "SUMMARY:Alice")),
						ETag:         "etag-a",
						LastModified: now,
					},
					"6:bob": {
						CalendarID:   6,
						UID:          "bob",
						ResourceName: "renamed",
						RawICAL:      buildCalendarObject(buildVEvent("bob", "SUMMARY:Bob")),
						ETag:         "etag-b",
						LastModified: now,
					},
				},
			}
			aclEntries := []store.ACLEntry{
				{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
				{ResourcePath: "/dav/calendars/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-properties"},
				{ResourcePath: "/dav/calendars/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/6", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
				{ResourcePath: "/dav/calendars/6", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "unbind"},
			}
			if method == "MOVE" {
				aclEntries = append(aclEntries, store.ACLEntry{
					ResourcePath:  "/dav/calendars/5",
					PrincipalHref: "/dav/principals/2/",
					IsGrant:       true,
					Privilege:     "unbind",
				})
			}
			h := &DavServer{store: &store.Store{
				Calendars:  calRepo,
				Events:     eventRepo,
				Locks:      &fakeLockRepo{},
				ACLEntries: &fakeACLRepo{entries: aclEntries},
			}}
			user := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}

			req := httptest.NewRequest(method, "/dav/calendars/5/alice.ics", nil)
			req.Header.Set("Destination", "https://example.com/dav/calendars/6/renamed.ics")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusForbidden {
				t.Fatalf("expected overwrite %s without rebinding privileges to be rejected, got %d: %s", method, rr.Code, rr.Body.String())
			}
			wantHref, wantPrivilege := "/dav/calendars/6", "unbind"
			for _, want := range []string{"<D:need-privileges>", "<D:href>" + wantHref + "</D:href>", "<D:" + wantPrivilege + "/>"} {
				if !strings.Contains(rr.Body.String(), want) {
					t.Errorf("overwrite %s rejection missing %q: %s", method, want, rr.Body.String())
				}
			}
			dest, _ := eventRepo.GetByResourceName(req.Context(), 6, "renamed")
			if dest == nil || dest.UID != "bob" {
				t.Fatalf("expected %s to preserve the existing destination event, got %#v", method, dest)
			}
			src, _ := eventRepo.GetByUID(req.Context(), 5, "alice")
			if src == nil {
				t.Fatalf("expected %s to preserve the source event on forbidden overwrite", method)
			}
		})
	}
}

func TestMoveContactRemovesDirectSourceLock(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: user.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
		},
	}
	lockToken := "opaquelocktoken:alice-lock"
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

	moveReq := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	moveReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
	moveReq.Header.Set("If", "(<"+lockToken+">)")
	moveReq = moveReq.WithContext(auth.WithUser(moveReq.Context(), user))
	moveRR := httptest.NewRecorder()
	h.Move(moveRR, moveReq)

	if moveRR.Code != http.StatusCreated {
		t.Fatalf("expected MOVE to succeed, got %d: %s", moveRR.Code, moveRR.Body.String())
	}

	putDestReq := newAddressBookPutRequest("/dav/addressbooks/6/copied.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Updated")))
	putDestReq = putDestReq.WithContext(auth.WithUser(putDestReq.Context(), user))
	putDestRR := httptest.NewRecorder()
	h.Put(putDestRR, putDestReq)

	if putDestRR.Code != http.StatusNoContent {
		t.Fatalf("expected MOVE source lock to be removed, got destination write status %d: %s", putDestRR.Code, putDestRR.Body.String())
	}
	if lock, _ := lockRepo.GetByToken(context.Background(), lockToken); lock != nil {
		t.Fatalf("MOVE retained source lock: %#v", lock)
	}

	putOldReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:new-alice", "FN:Replacement Alice")))
	putOldReq = putOldReq.WithContext(auth.WithUser(putOldReq.Context(), user))
	putOldRR := httptest.NewRecorder()
	h.Put(putOldRR, putOldReq)

	if putOldRR.Code != http.StatusCreated {
		t.Fatalf("expected old path to be unlocked after move, got %d: %s", putOldRR.Code, putOldRR.Body.String())
	}
}

func TestMoveContactOverwritePreservesDestinationDAVState(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: user.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
			"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
		},
	}
	srcToken := "opaquelocktoken:source-lock"
	destToken := "opaquelocktoken:dest-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			srcToken: {
				Token:        srcToken,
				ResourcePath: "/dav/addressbooks/5/alice",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
			destToken: {
				Token:        destToken,
				ResourcePath: "/dav/addressbooks/6/renamed",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	moveReq := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	moveReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
	moveReq.Header.Set("Overwrite", "T")
	moveReq.Header.Set("If", "</dav/addressbooks/5/alice.vcf> (<"+srcToken+">) </dav/addressbooks/6/renamed.vcf> (<"+destToken+">)")
	moveReq = moveReq.WithContext(auth.WithUser(moveReq.Context(), user))
	moveRR := httptest.NewRecorder()
	h.Move(moveRR, moveReq)

	if moveRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE to succeed, got %d: %s", moveRR.Code, moveRR.Body.String())
	}

	putReq := newAddressBookPutRequest("/dav/addressbooks/6/renamed.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Updated")))
	putReq.Header.Set("If", "(<"+srcToken+">)")
	putReq = putReq.WithContext(auth.WithUser(putReq.Context(), user))
	putRR := httptest.NewRecorder()
	h.Put(putRR, putReq)

	if putRR.Code != http.StatusLocked {
		t.Fatalf("expected source lock to be removed while the destination lock remains, got %d: %s", putRR.Code, putRR.Body.String())
	}

	putReq = newAddressBookPutRequest("/dav/addressbooks/6/renamed.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Updated Again")))
	putReq.Header.Set("If", "(<"+destToken+">)")
	putReq = putReq.WithContext(auth.WithUser(putReq.Context(), user))
	putRR = httptest.NewRecorder()
	h.Put(putRR, putReq)

	if putRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwritten destination lock token to remain valid, got %d: %s", putRR.Code, putRR.Body.String())
	}

	getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/6/renamed.vcf", nil)
	getReq = getReq.WithContext(auth.WithUser(getReq.Context(), delegate))
	getRR := httptest.NewRecorder()
	h.Get(getRR, getReq)

	if getRR.Code != http.StatusNotFound {
		t.Fatalf("expected overwrite MOVE to clear destination ACL state, got %d: %s", getRR.Code, getRR.Body.String())
	}
}

func TestMoveContactRebindsACLToDestination(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: &fakeLockRepo{}, ACLEntries: aclRepo}}

	moveReq := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	moveReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
	moveReq = moveReq.WithContext(auth.WithUser(moveReq.Context(), owner))
	moveRR := httptest.NewRecorder()
	h.Move(moveRR, moveReq)

	if moveRR.Code != http.StatusCreated {
		t.Fatalf("expected MOVE to succeed, got %d: %s", moveRR.Code, moveRR.Body.String())
	}

	getDestReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/6/copied.vcf", nil)
	getDestReq = getDestReq.WithContext(auth.WithUser(getDestReq.Context(), delegate))
	getDestRR := httptest.NewRecorder()
	h.Get(getDestRR, getDestReq)

	if getDestRR.Code != http.StatusOK {
		t.Fatalf("expected moved ACL to grant delegate read access at destination, got %d: %s", getDestRR.Code, getDestRR.Body.String())
	}

	recreateReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:replacement", "FN:Replacement Alice")))
	recreateReq = recreateReq.WithContext(auth.WithUser(recreateReq.Context(), owner))
	recreateRR := httptest.NewRecorder()
	h.Put(recreateRR, recreateReq)

	if recreateRR.Code != http.StatusCreated {
		t.Fatalf("expected owner to recreate source path after move, got %d: %s", recreateRR.Code, recreateRR.Body.String())
	}

	getOldReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
	getOldReq = getOldReq.WithContext(auth.WithUser(getOldReq.Context(), delegate))
	getOldRR := httptest.NewRecorder()
	h.Get(getOldRR, getOldReq)

	if getOldRR.Code != http.StatusNotFound {
		t.Fatalf("expected source ACL to be removed after move, got %d: %s", getOldRR.Code, getOldRR.Body.String())
	}
}

func TestCopyContactOverwriteClearsDestinationDAVState(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
			"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
		},
	}
	destToken := "opaquelocktoken:dest-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			destToken: {
				Token:        destToken,
				ResourcePath: "/dav/addressbooks/6/renamed",
				UserID:       owner.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{
		AddressBooks: bookRepo,
		Contacts:     contactRepo,
		Locks:        lockRepo,
		ACLEntries:   aclRepo,
	}}

	copyReq := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
	copyReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
	copyReq.Header.Set("Overwrite", "T")
	copyReq.Header.Set("If", "</dav/addressbooks/6/renamed.vcf> (<"+destToken+">)")
	copyReq = copyReq.WithContext(auth.WithUser(copyReq.Context(), owner))
	copyRR := httptest.NewRecorder()
	h.Copy(copyRR, copyReq)

	if copyRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite COPY to succeed, got %d: %s", copyRR.Code, copyRR.Body.String())
	}
	if _, ok := lockRepo.locks[destToken]; !ok {
		t.Fatalf("expected overwrite COPY to preserve destination lock state, got %#v", lockRepo.locks)
	}
	if entries, _ := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/6/renamed"); len(entries) != 0 {
		t.Fatalf("expected overwrite COPY to clear destination ACL state, got %#v", entries)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/6/renamed.vcf", nil)
	getReq = getReq.WithContext(auth.WithUser(getReq.Context(), delegate))
	getRR := httptest.NewRecorder()
	h.Get(getRR, getReq)

	if getRR.Code != http.StatusNotFound {
		t.Fatalf("expected overwrite COPY to clear destination ACL access, got %d: %s", getRR.Code, getRR.Body.String())
	}
}

func TestCopyCalendarOverwriteClearsDestinationDAVState(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now}, Editor: true},
			{Calendar: store.Calendar{ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now}, Editor: true},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"5:alice": {CalendarID: 5, UID: "alice", ResourceName: "alice", RawICAL: buildCalendarObject(buildVEvent("alice", "SUMMARY:Alice")), ETag: "etag-a", LastModified: now},
			"6:bob":   {CalendarID: 6, UID: "bob", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("bob", "SUMMARY:Bob")), ETag: "etag-b", LastModified: now},
		},
	}
	destToken := "opaquelocktoken:dest-calendar-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			destToken: {
				Token:        destToken,
				ResourcePath: "/dav/calendars/6/renamed",
				UserID:       owner.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars:         calRepo,
		Events:            eventRepo,
		CalendarTransfers: eventRepo,
		Locks:             lockRepo,
		ACLEntries:        aclRepo,
	}}

	copyReq := httptest.NewRequest("COPY", "/dav/calendars/5/alice.ics", nil)
	copyReq.Header.Set("Destination", "https://example.com/dav/calendars/6/renamed.ics")
	copyReq.Header.Set("Overwrite", "T")
	copyReq.Header.Set("If", "</dav/calendars/6/renamed.ics> (<"+destToken+">)")
	copyReq = copyReq.WithContext(auth.WithUser(copyReq.Context(), owner))
	copyRR := httptest.NewRecorder()
	h.Copy(copyRR, copyReq)

	if copyRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite COPY to succeed, got %d: %s", copyRR.Code, copyRR.Body.String())
	}
	if _, ok := lockRepo.locks[destToken]; !ok {
		t.Fatalf("expected overwrite COPY to preserve destination lock state, got %#v", lockRepo.locks)
	}
}

func TestContactWritesFailClosedOnLookupErrors(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source"},
			6: {ID: 6, UserID: user.ID, Name: "Destination"},
		},
	}

	t.Run("put", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts:             map[string]*store.Contact{},
			getByResourceNameErr: errors.New("resource lookup failed"),
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected PUT lookup failure to return 500, got %d: %s", rr.Code, rr.Body.String())
		}
		if len(contactRepo.contacts) != 0 {
			t.Fatalf("expected PUT lookup failure to avoid writes, got %#v", contactRepo.contacts)
		}
	})

	t.Run("put uid lookup", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts:       map[string]*store.Contact{},
			getByUIDErr:    errors.New("uid lookup failed"),
			getByUIDErrKey: "5:alice",
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected PUT UID lookup failure to return 500, got %d: %s", rr.Code, rr.Body.String())
		}
		if len(contactRepo.contacts) != 0 {
			t.Fatalf("expected PUT UID lookup failure to avoid writes, got %#v", contactRepo.contacts)
		}
	})

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(strings.ToLower(method)+" destination name lookup", func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {
						AddressBookID: 5,
						UID:           "alice",
						ResourceName:  "alice",
						RawVCard:      buildVCard("3.0", "UID:alice", "FN:Alice Example"),
						ETag:          "etag-alice",
					},
				},
				getByResourceNameErr:    errors.New("destination lookup failed"),
				getByResourceNameErrKey: "6:copied",
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("expected %s lookup failure to return 500, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if _, ok := contactRepo.contacts["6:alice"]; ok {
				t.Fatalf("expected %s lookup failure to avoid destination writes, got %#v", method, contactRepo.contacts)
			}
			if _, ok := contactRepo.contacts["5:alice"]; !ok {
				t.Fatalf("expected %s lookup failure to preserve source, got %#v", method, contactRepo.contacts)
			}
		})

		t.Run(strings.ToLower(method)+" source lookup", func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {
						AddressBookID: 5,
						UID:           "alice",
						ResourceName:  "alice",
						RawVCard:      buildVCard("3.0", "UID:alice", "FN:Alice Example"),
						ETag:          "etag-alice",
					},
				},
				getByResourceNameErr:    errors.New("source lookup failed"),
				getByResourceNameErrKey: "5:alice",
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("expected %s source lookup failure to return 500, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if _, ok := contactRepo.contacts["6:alice"]; ok {
				t.Fatalf("expected %s source lookup failure to avoid destination writes, got %#v", method, contactRepo.contacts)
			}
		})

		t.Run(strings.ToLower(method)+" destination uid lookup", func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {
						AddressBookID: 5,
						UID:           "alice",
						ResourceName:  "alice",
						RawVCard:      buildVCard("3.0", "UID:alice", "FN:Alice Example"),
						ETag:          "etag-alice",
					},
				},
				getByUIDErr:    errors.New("destination uid lookup failed"),
				getByUIDErrKey: "6:alice",
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("expected %s destination UID lookup failure to return 500, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if _, ok := contactRepo.contacts["6:alice"]; ok {
				t.Fatalf("expected %s destination UID lookup failure to avoid destination writes, got %#v", method, contactRepo.contacts)
			}
			if _, ok := contactRepo.contacts["5:alice"]; !ok {
				t.Fatalf("expected %s destination UID lookup failure to preserve source, got %#v", method, contactRepo.contacts)
			}
		})
	}
}

func TestCopyMoveAmbiguousSourceCalendarReturns409(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Dup"}, Editor: true},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Dup"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/dav/calendars/Dup/event.ics", nil)
			req.Header.Set("Destination", "/dav/calendars/1/copy.ics")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.Copy(rr, req)
			} else {
				h.Move(rr, req)
			}

			if rr.Code != http.StatusConflict {
				t.Fatalf("%s with ambiguous source calendar = %d, want 409: %s", method, rr.Code, rr.Body.String())
			}
		})
	}
}
