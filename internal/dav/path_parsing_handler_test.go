package dav

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestParseResourcePathAcceptsAbsoluteHref(t *testing.T) {
	id, uid, ok := parseResourcePath("https://cal.example.com/dav/calendars/42/test-event.ics", "/dav/calendars")
	if !ok {
		t.Fatalf("expected absolute href to be parsed")
	}
	if id != 42 {
		t.Fatalf("expected id 42, got %d", id)
	}
	if uid != "test-event" {
		t.Fatalf("expected uid test-event, got %q", uid)
	}
}

func TestParseResourcePathRejectsInvalid(t *testing.T) {
	tests := []string{
		"",
		"/dav/calendars/not-a-number/test-event.ics",
		"/dav/calendars/2/",
		"/dav/calendars//missing.ics",
		"/dav/addressbooks/2/",
	}
	for _, raw := range tests {
		if _, _, ok := parseResourcePath(raw, "/dav/calendars"); ok {
			t.Fatalf("expected %q to be rejected", raw)
		}
	}
}

func TestCollectionSegmentResolutionIsMemoizedAcrossPathConsumers(t *testing.T) {
	repo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: repo}}
	user := &store.User{ID: 1}
	ctx := withDAVRequestState(context.Background())

	for i := 0; i < 3; i++ {
		id, resource, matched, err := h.parseCalendarResourcePath(ctx, user, "/dav/calendars/Work/event.ics")
		if err != nil || !matched || id != 2 || resource != "event" {
			t.Fatalf("resolution %d = (%d, %q, %v, %v)", i, id, resource, matched, err)
		}
	}
	if repo.listAccessibleCalls != 1 {
		t.Fatalf("collection alias was resolved %d times, want 1", repo.listAccessibleCalls)
	}
}

func TestMissingCollectionSegmentResolutionIsMemoizedAcrossPathConsumers(t *testing.T) {
	repo := &fakeCalendarRepo{}
	h := &DavServer{store: &store.Store{Calendars: repo}}
	user := &store.User{ID: 1}
	ctx := withDAVRequestState(context.Background())

	for i := 0; i < 3; i++ {
		_, resource, matched, err := h.parseCalendarResourcePath(ctx, user, "/dav/calendars/missing/event.ics")
		if !errors.Is(err, store.ErrNotFound) || !matched || resource != "event" {
			t.Fatalf("resolution %d = (%q, %v, %v)", i, resource, matched, err)
		}
	}
	if repo.listAccessibleCalls != 1 {
		t.Fatalf("missing collection alias was resolved %d times, want 1", repo.listAccessibleCalls)
	}
}

func TestLoadCalendarNotFound(t *testing.T) {
	h := &DavServer{store: &store.Store{Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{}}}}
	if _, err := h.loadCalendar(context.Background(), &store.User{ID: 1}, 10); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestLoadAddressBookWrongUser(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			1: {ID: 1, UserID: 2, Name: "Other"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	if _, err := h.loadAddressBook(context.Background(), &store.User{ID: 1}, 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

// The canonical path drops the collection's own extension, in any case, and
// keeps every other one as part of the name.
func TestCanonicalDAVPathUsesExtensionlessResourceIdentity(t *testing.T) {
	slug := "work"
	h := &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{
			accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", Slug: &slug}, Editor: true},
			},
			calendars: map[int64]*store.Calendar{
				2: {ID: 2, UserID: 1, Name: "Work", Slug: &slug},
			},
		},
		AddressBooks: &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
			},
		},
	}}
	user := &store.User{ID: 1}

	tests := []struct {
		path string
		want string
	}{
		{path: "/dav/calendars/2/event.ics", want: "/dav/calendars/2/event"},
		{path: "/dav/calendars/work/event.ICS", want: "/dav/calendars/2/event"},
		{path: "/dav/calendars/work/event.txt", want: "/dav/calendars/2/event.txt"},
		{path: "/dav/addressbooks/5/alice.vcf", want: "/dav/addressbooks/5/alice"},
		{path: "/dav/addressbooks/Contacts/alice.txt", want: "/dav/addressbooks/5/alice.txt"},
		{path: "/dav/addressbooks/Contacts/alice@example.com", want: "/dav/addressbooks/5/alice@example.com"},
	}

	for _, tc := range tests {
		got, err := h.canonicalDAVPath(context.Background(), user, tc.path)
		if err != nil {
			t.Fatalf("canonicalDAVPath(%q) error = %v", tc.path, err)
		}
		if got != tc.want {
			t.Fatalf("canonicalDAVPath(%q) = %q, want %q", tc.path, got, tc.want)
		}
	}
}

func TestIsResourceOwnerParsesPrincipalIDPositionally(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := &DavServer{store: &store.Store{}}

	if owner, err := h.isResourceOwner(context.Background(), user, "/dav/principals/1/"); err != nil || !owner {
		t.Fatal("expected authenticated principal path to be owned by the matching user")
	}
	if owner, err := h.isResourceOwner(context.Background(), user, "/dav/principals/settings/1/"); err != nil || owner {
		t.Fatal("expected nested principal path with user ID in a later segment to not be treated as owner path")
	}
}

func TestAddressBookHandlersRejectExtraResourcePathSegments(t *testing.T) {
	user := &store.User{ID: 1}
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
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

	t.Run("get", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf/extra", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Get(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("expected GET on nested address object path to return 404, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("propfind", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/alice.vcf/extra", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("expected PROPFIND on nested address object path to return 404, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}
