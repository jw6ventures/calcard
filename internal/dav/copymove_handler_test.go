package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// overwriteFailureFixture is a server whose COPY or MOVE backend fails over an
// existing destination.
type overwriteFailureFixture struct {
	h *DavServer
	// destinationETag reads the destination the failed request targeted.
	destinationETag func(ctx context.Context) (etag string, found bool)
	eagerDeletes    func() int
}

func TestCopyAndMoveOverwriteFailurePreservesExistingDestination(t *testing.T) {
	user := &store.User{ID: 1}
	tests := []struct {
		name        string
		method      string
		source      string
		destination string
		destName    string
		fixture     func(method, destName string) overwriteFailureFixture
	}{
		{name: "calendar copy", method: "COPY", source: "/dav/calendars/2/event.ics", destination: "/dav/calendars/3/copied.ics", destName: "copied", fixture: calendarOverwriteFailureFixture},
		{name: "calendar move", method: "MOVE", source: "/dav/calendars/2/event.ics", destination: "/dav/calendars/3/moved.ics", destName: "moved", fixture: calendarOverwriteFailureFixture},
		{name: "contact copy", method: "COPY", source: "/dav/addressbooks/5/alice.vcf", destination: "/dav/addressbooks/6/copied.vcf", destName: "copied", fixture: contactOverwriteFailureFixture},
		{name: "contact move", method: "MOVE", source: "/dav/addressbooks/5/alice.vcf", destination: "/dav/addressbooks/6/moved.vcf", destName: "moved", fixture: contactOverwriteFailureFixture},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fixture := tc.fixture(tc.method, tc.destName)
			req := newCopyMoveRequest(tc.method, tc.source, tc.destination, user)

			rr := serveCopyMove(fixture.h, req)

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("expected 500, got %d", rr.Code)
			}
			if etag, found := fixture.destinationETag(req.Context()); !found || etag != "etag-dest" {
				t.Fatalf("expected existing destination to be preserved, got ETag %q (found %v)", etag, found)
			}
			if deletes := fixture.eagerDeletes(); deletes != 0 {
				t.Fatalf("expected no eager destination delete, got %d", deletes)
			}
		})
	}
}

func TestCopyGeneratesFreshETagsOnRepeatedOverwrite(t *testing.T) {
	user := &store.User{ID: 1}
	tests := []struct {
		name        string
		server      func() *DavServer
		source      string
		destination string
	}{
		{name: "calendar", server: freshETagCalendarServer, source: "/dav/calendars/2/event.ics", destination: "/dav/calendars/3/copied.ics"},
		{name: "contact", server: freshETagAddressBookServer, source: "/dav/addressbooks/5/alice.vcf", destination: "/dav/addressbooks/6/copied.vcf"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.server()
			rr1 := serveCopyMove(h, newCopyMoveRequest("COPY", tc.source, tc.destination, user))
			rr2 := serveCopyMove(h, newCopyMoveRequest("COPY", tc.source, tc.destination, user))

			if rr1.Code != http.StatusNoContent || rr2.Code != http.StatusNoContent {
				t.Fatalf("expected repeated %s COPY overwrite to return 204, got %d and %d", tc.name, rr1.Code, rr2.Code)
			}
			etag1 := strings.Trim(rr1.Header().Get("ETag"), "\"")
			etag2 := strings.Trim(rr2.Header().Get("ETag"), "\"")
			if etag1 == "" || etag2 == "" {
				t.Fatalf("expected COPY responses to include ETags, got %q and %q", etag1, etag2)
			}
			if etag1 == etag2 {
				t.Fatalf("expected repeated %s COPY overwrite to generate a fresh ETag, got %q twice", tc.name, etag1)
			}
		})
	}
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
		h.ServeHTTP(rr, req)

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
		h.ServeHTTP(rr, req)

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

func TestTransferUIDHeldElsewhere(t *testing.T) {
	tests := []struct {
		name           string
		sameCollection bool
		holder         string
		want           bool
	}{
		{"holder is the source in its own collection", true, "src", false},
		{"holder is the destination in another collection", false, "dest", false},
		{"holder is a third resource in another collection", false, "other", true},
		{"holder is a third resource in the same collection", true, "other", true},
		{"holder shares the source's name in another collection", false, "src", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := transferUIDHeldElsewhere(tt.sameCollection, tt.holder, "src", "dest"); got != tt.want {
				t.Fatalf("transferUIDHeldElsewhere = %v, want %v", got, tt.want)
			}
		})
	}
}
