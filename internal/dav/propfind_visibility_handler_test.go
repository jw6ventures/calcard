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

func TestPropfindCalendarCollectionDoesNotOverAdvertisePartialWritePrivileges(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			delegate.ID: {
				{
					Calendar:   store.Calendar{ID: 5, UserID: owner.ID, Name: "Shared", UpdatedAt: now},
					Shared:     true,
					Editor:     false,
					Privileges: store.CalendarPrivileges{Read: true, ReadFreeBusy: true, Bind: true},
				},
			},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Shared", UpdatedAt: now},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/5/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/5/")
	resp.assertPrivileges(t, davQN("read"), calQN("read-free-busy"), davQN("bind"))
}

func TestCurrentUserPrivilegeSetForCalendarOmitsDeniedReadFreeBusyAndTheReadContainingIt(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Shared"},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read-free-busy"},
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}

	privilegeSet, err := h.currentUserPrivilegeSetForPath(context.Background(), delegate, "/dav/calendars/5/")
	if err != nil {
		t.Fatal(err)
	}
	if privilegeSet == nil {
		t.Fatal("expected privilege set for writable calendar")
	}
	// CalCard's DAV:read contains read-free-busy, and RFC 3744 section 3.12
	// makes an aggregate equivalent to what it contains, so the refused
	// read-free-busy leaves DAV:read unreported as well.
	for _, held := range privilegeSet.Privileges {
		if held.Read != nil || held.ReadFreeBusy != nil {
			t.Fatalf("expected neither DAV:read nor the denied read-free-busy, got %#v", privilegeSet.Privileges)
		}
	}
	if len(privilegeSet.Privileges) == 0 {
		t.Fatal("expected the write privileges the delegate holds")
	}
}

func TestPropfindHidesBindOnlyCalendarCollections(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			delegate.ID: {
				{
					Calendar:   store.Calendar{ID: 8, UserID: owner.ID, Name: "Inbox", UpdatedAt: now},
					Shared:     true,
					Privileges: store.CalendarPrivileges{Bind: true},
				},
			},
		},
		calendars: map[int64]*store.Calendar{
			8: {ID: 8, UserID: owner.ID, Name: "Inbox", UpdatedAt: now},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/8", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}, ACLEntries: aclRepo}}

	rootReq := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	rootReq.Header.Set("Depth", "1")
	rootReq = rootReq.WithContext(auth.WithUser(rootReq.Context(), delegate))
	rootRR := httptest.NewRecorder()

	h.ServeHTTP(rootRR, rootReq)

	decodeMultistatus(t, rootRR).assertHrefs(t, "/dav/calendars/", birthdayCalendarHref())

	calReq := httptest.NewRequest("PROPFIND", "/dav/calendars/8/", nil)
	calReq.Header.Set("Depth", "0")
	calReq = calReq.WithContext(auth.WithUser(calReq.Context(), delegate))
	calRR := httptest.NewRecorder()

	h.ServeHTTP(calRR, calReq)

	if calRR.Code != http.StatusNotFound {
		t.Fatalf("bind-only direct PROPFIND status = %d, want 404: %s", calRR.Code, calRR.Body.String())
	}
}

func TestPropfindHidesCalendarCollectionsWithoutRead(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	now := store.Now()
	reviewSlug := "review"

	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			delegate.ID: {
				{
					Calendar:   store.Calendar{ID: 9, UserID: owner.ID, Name: "Drafts", UpdatedAt: now},
					Shared:     true,
					Privileges: store.CalendarPrivileges{WriteContent: true},
				},
				{
					Calendar:   store.Calendar{ID: 10, UserID: owner.ID, Name: "Archive", UpdatedAt: now},
					Shared:     true,
					Privileges: store.CalendarPrivileges{Unbind: true},
				},
				{
					Calendar:   store.Calendar{ID: 11, UserID: owner.ID, Name: "Review", Slug: &reviewSlug, UpdatedAt: now},
					Shared:     true,
					Privileges: store.CalendarPrivileges{ReadFreeBusy: true},
				},
			},
		},
		calendars: map[int64]*store.Calendar{
			9:  {ID: 9, UserID: owner.ID, Name: "Drafts", UpdatedAt: now},
			10: {ID: 10, UserID: owner.ID, Name: "Archive", UpdatedAt: now},
			11: {ID: 11, UserID: owner.ID, Name: "Review", Slug: &reviewSlug, UpdatedAt: now},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		{ResourcePath: "/dav/calendars/10", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
		{ResourcePath: "/dav/calendars/11", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read-free-busy"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}, ACLEntries: aclRepo}}

	rootReq := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	rootReq.Header.Set("Depth", "1")
	rootReq = rootReq.WithContext(auth.WithUser(rootReq.Context(), delegate))
	rootRR := httptest.NewRecorder()

	h.ServeHTTP(rootRR, rootReq)

	decodeMultistatus(t, rootRR).assertHrefs(t,
		"/dav/calendars/",
		birthdayCalendarHref(),
	)

	tests := []struct {
		name string
		path string
	}{
		{name: "write-content by id", path: "/dav/calendars/9/"},
		{name: "unbind by id", path: "/dav/calendars/10/"},
		{name: "read-free-busy by slug", path: "/dav/calendars/review/"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("PROPFIND", tc.path, nil)
			req.Header.Set("Depth", "0")
			req = req.WithContext(auth.WithUser(req.Context(), delegate))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusNotFound {
				t.Fatalf("PROPFIND status = %d, want 404: %s", rr.Code, rr.Body.String())
			}
		})
	}
}

func TestPropfindObjectGrantDoesNotExposeParentCalendar(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 12, UserID: owner.ID, Name: "Object Shared", UpdatedAt: now}, Editor: true},
			},
			delegate.ID: {
				{Calendar: store.Calendar{ID: 12, UserID: owner.ID, Name: "Object Shared", UpdatedAt: now}, Shared: true, PrivilegesResolved: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			12: {ID: 12, UserID: owner.ID, Name: "Object Shared", UpdatedAt: now},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"12:special": {
				CalendarID:   12,
				UID:          "special",
				ResourceName: "special",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:special\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-special",
			},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/12/special", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}

	rootReq := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	rootReq.Header.Set("Depth", "1")
	rootReq = rootReq.WithContext(auth.WithUser(rootReq.Context(), delegate))
	rootRR := httptest.NewRecorder()

	h.ServeHTTP(rootRR, rootReq)

	decodeMultistatus(t, rootRR).assertHrefs(t, "/dav/calendars/", birthdayCalendarHref())

	calReq := httptest.NewRequest("PROPFIND", "/dav/calendars/12/", nil)
	calReq.Header.Set("Depth", "0")
	calReq = calReq.WithContext(auth.WithUser(calReq.Context(), delegate))
	calRR := httptest.NewRecorder()

	h.ServeHTTP(calRR, calReq)

	if calRR.Code != http.StatusNotFound {
		t.Fatalf("collection PROPFIND status = %d, want 404: %s", calRR.Code, calRR.Body.String())
	}

	objectReq := httptest.NewRequest("PROPFIND", "/dav/calendars/12/special.ics", nil)
	objectReq.Header.Set("Depth", "0")
	objectReq = objectReq.WithContext(auth.WithUser(objectReq.Context(), delegate))
	objectRR := httptest.NewRecorder()
	h.ServeHTTP(objectRR, objectReq)
	decodeMultistatus(t, objectRR).assertHrefs(t, "/dav/calendars/12/special.ics")
}

func TestPropfindDiscoveryExcludesCalendarsWithOnlyObjectLevelDenyACE(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 13, UserID: owner.ID, Name: "Hidden By Deny", UpdatedAt: now}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			13: {ID: 13, UserID: owner.ID, Name: "Hidden By Deny", UpdatedAt: now},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"13:secret": {
				CalendarID:   13,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:secret\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-secret",
			},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/13/secret", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}

	rootReq := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	rootReq.Header.Set("Depth", "1")
	rootReq = rootReq.WithContext(auth.WithUser(rootReq.Context(), delegate))
	rootRR := httptest.NewRecorder()

	h.ServeHTTP(rootRR, rootReq)

	decodeMultistatus(t, rootRR).assertHrefs(t, "/dav/calendars/", birthdayCalendarHref())
}

func TestPropfindAddressBookCurrentUserPrivilegeSetForDelegate(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Contacts"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}
	privs, err := h.currentUserPrivilegeSetForPath(context.Background(), delegate, "/dav/addressbooks/5/")
	if err != nil {
		t.Fatal(err)
	}
	if privs == nil || len(privs.Privileges) == 0 {
		t.Fatalf("expected computed privilege set for delegate, got %#v", privs)
	}

	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	for _, needle := range []string{"current-user-privilege-set", "<d:read", "<d:bind", "<d:write-content"} {
		if !strings.Contains(respBody, needle) {
			t.Fatalf("expected PROPFIND response to include %q, got %s", needle, respBody)
		}
	}
}

func TestPropfindCalendarCurrentUserPrivilegeSetForDelegate(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}, Editor: true},
			},
			delegate.ID: {
				{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}, Shared: true, PrivilegesResolved: true, Privileges: store.CalendarPrivileges{ReadFreeBusy: true}},
			},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Work"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}
	privs, err := h.currentUserPrivilegeSetForPath(context.Background(), delegate, "/dav/calendars/5/")
	if err != nil {
		t.Fatal(err)
	}
	if privs == nil || len(privs.Privileges) == 0 {
		t.Fatalf("expected computed privilege set for delegate, got %#v", privs)
	}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/5/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	for _, needle := range []string{"current-user-privilege-set", "<d:read", "<d:bind", "<d:write-content"} {
		if !strings.Contains(respBody, needle) {
			t.Fatalf("expected PROPFIND response to include %q, got %s", needle, respBody)
		}
	}
}

func TestCalendarCurrentUserPrivilegeSetForReadFreeBusyDelegate(t *testing.T) {
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: 1, Name: "Work"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read-free-busy"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}

	privs, err := h.currentUserPrivilegeSetForPath(context.Background(), delegate, "/dav/calendars/5/")
	if err != nil {
		t.Fatal(err)
	}
	if privs == nil {
		t.Fatal("expected computed privilege set for read-free-busy delegate")
	}
	if len(privs.Privileges) != 1 || privs.Privileges[0].ReadFreeBusy == nil {
		t.Fatalf("expected only read-free-busy privilege, got %#v", privs)
	}
	if privs.Privileges[0].Read != nil {
		t.Fatalf("did not expect DAV:read privilege, got %#v", privs)
	}
}

func TestCalendarCurrentUserPrivilegeSetOmitsAggregateWriteWhenSubPrivilegeDenied(t *testing.T) {
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: 1, Name: "Work"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "write-content"},
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}

	privs, err := h.currentUserPrivilegeSetForPath(context.Background(), delegate, "/dav/calendars/5/")
	if err != nil {
		t.Fatal(err)
	}
	if privs == nil {
		t.Fatal("expected computed privilege set")
	}
	for _, privilege := range privs.Privileges {
		if privilege.Write != nil {
			t.Fatalf("did not expect aggregate write privilege when write-content is denied, got %#v", privs)
		}
	}
}

func TestPropfindCalendarDiscoveryExcludesReadFreeBusyOnlyCalendars(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}, Editor: true},
			},
			delegate.ID: {
				{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}, Shared: true, PrivilegesResolved: true, Privileges: store.CalendarPrivileges{Read: true}},
			},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Work"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read-free-busy"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}

	t.Run("calendar home discovery", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/", birthdayCalendarHref())
	})

	t.Run("direct collection propfind", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/calendars/5/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404: %s", rr.Code, rr.Body.String())
		}
	})
}

func TestPropfindCalendarDiscoveryIncludesACLGrantedCalendars(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}, Editor: true},
			},
			delegate.ID: {
				{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}, Shared: true, PrivilegesResolved: true, Privileges: store.CalendarPrivileges{Read: true}},
			},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Work"},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		}},
	}}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/", birthdayCalendarHref(), "/dav/calendars/5/")
}

func TestPropfindAddressBookObjectACLUsesCanonicalStoredPath(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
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
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:acl/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/addressbooks/5/alice.vcf")
	aces := resp.aces(t)
	if len(aces) != 2 {
		t.Fatalf("DAV:acl carries %d ACEs, want the protected owner ACE and the stored ACE", len(aces))
	}
	assertSoleHref(t, aces[1].child(t, davQN("principal")), "/dav/principals/2/")
	if got := qnList(acePrivileges(t, aces[1], davQN("grant"))); got != qnString(davQN("read")) {
		t.Errorf("ACE grants %s, want %s", got, qnString(davQN("read")))
	}
}

func TestPropfindCalendarObjectHidesDeniedEvent(t *testing.T) {
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: 1, Name: "Work"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"5:event": {
				CalendarID:   5,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-event",
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/calendars/5/event", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getetag/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/5/event.ics", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/5/event.ics")
	resp.assertPropAbsent(t, davQN("getetag"))
	if code := statusCodeFromLine(t, resp.Status); code != http.StatusNotFound {
		t.Errorf("denied object response status = %d, want 404 Not Found", code)
	}
}

func TestPropfindAddressBookDepthOneFiltersDeniedContacts(t *testing.T) {
	now := store.Now()
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}

	newHandler := func(denySecret bool) *DavServer {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:public": {AddressBookID: 5, UID: "public", ResourceName: "public", RawVCard: buildVCard("3.0", "UID:public", "FN:Public"), ETag: "etag-public", LastModified: now},
				"5:secret": {AddressBookID: 5, UID: "secret", ResourceName: "secret", RawVCard: buildVCard("3.0", "UID:secret", "FN:Secret"), ETag: "etag-secret", LastModified: now},
			},
		}
		entries := []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		}
		if denySecret {
			entries = append(entries, store.ACLEntry{
				ResourcePath:  "/dav/addressbooks/5/secret",
				PrincipalHref: "/dav/principals/2/",
				IsGrant:       false,
				Privilege:     "read",
			})
		}
		return &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: &fakeACLRepo{entries: entries}}}
	}

	t.Run("positive_includes_visible_members", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		newHandler(false).ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		for _, want := range []string{"public.vcf", "secret.vcf"} {
			if !strings.Contains(respBody, want) {
				t.Fatalf("expected PROPFIND response to include %q, got %s", want, respBody)
			}
		}
	})

	t.Run("negative_omits_denied_members", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		newHandler(true).ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "public.vcf") {
			t.Fatalf("expected PROPFIND response to include visible contact, got %s", respBody)
		}
		if strings.Contains(respBody, "secret.vcf") {
			t.Fatalf("expected PROPFIND response to omit denied contact, got %s", respBody)
		}
	})
}

func TestPropfindAddressBookHomeSetIncludesACLSharedBooks(t *testing.T) {
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			2: {ID: 2, UserID: user.ID, Name: "Owned"},
			5: {ID: 5, UserID: 1, Name: "Shared"},
		},
		accessibleByUser: map[int64][]store.AddressBook{
			user.ID: {
				{ID: 2, UserID: user.ID, Name: "Owned"},
				{ID: 5, UserID: 1, Name: "Shared"},
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:displayname/>
    <d:resourcetype/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t,
		"/dav/addressbooks/",
		"/dav/addressbooks/2/",
		"/dav/addressbooks/5/",
	)
}

func TestPropfindObjectGrantDoesNotExposeParentAddressBook(t *testing.T) {
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
	book := store.AddressBook{ID: 5, UserID: 1, Name: "Private"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{5: &book},
		accessibleByUser: map[int64][]store.AddressBook{
			user.ID: {book},
		},
	}
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{
		"5:shared": {AddressBookID: 5, UID: "shared", ResourceName: "shared", RawVCard: buildVCard("3.0", "UID:shared", "FN:Shared"), ETag: "etag"},
	}}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{{
		ResourcePath: "/dav/addressbooks/5/shared", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read",
	}}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

	homeReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/", nil)
	homeReq.Header.Set("Depth", "1")
	homeReq = homeReq.WithContext(auth.WithUser(homeReq.Context(), user))
	homeRR := httptest.NewRecorder()
	h.ServeHTTP(homeRR, homeReq)
	decodeMultistatus(t, homeRR).assertHrefs(t, "/dav/addressbooks/")

	objectReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/shared.vcf", nil)
	objectReq.Header.Set("Depth", "0")
	objectReq = objectReq.WithContext(auth.WithUser(objectReq.Context(), user))
	objectRR := httptest.NewRecorder()
	h.ServeHTTP(objectRR, objectReq)
	decodeMultistatus(t, objectRR).assertHrefs(t, "/dav/addressbooks/5/shared.vcf")
}
