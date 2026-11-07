package dav

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestACLNormalizesPrincipalHrefWithoutTrailingSlash(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	user2 := &store.User{ID: 2, PrimaryEmail: "user2@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Shared Contacts"},
		},
	}
	aclRepo := &fakeACLRepo{}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2</D:href></D:principal>
    <D:grant>
      <D:privilege><D:read/></D:privilege>
    </D:grant>
  </D:ace>
</D:acl>`

	req := httptest.NewRequest("ACL", "/dav/addressbooks/5/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), owner))
	rr := httptest.NewRecorder()
	h.Acl(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected ACL to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	granted, err := h.checkACLPrivilege(context.Background(), user2, "/dav/addressbooks/5", "read")
	if err != nil {
		t.Fatalf("checkACLPrivilege() error = %v", err)
	}
	if !granted {
		t.Fatal("expected normalized principal href to grant read access")
	}
}

func TestACLRejectsInvalidPrivileges(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Shared Contacts"},
		},
	}

	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{
			name:       "unsupported privilege element",
			wantStatus: http.StatusForbidden,
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant>
				<D:privilege><D:unknown-privilege/></D:privilege>
    </D:grant>
  </D:ace>
</D:acl>`,
		},
		{
			name:       "mixed valid and unsupported privileges",
			wantStatus: http.StatusForbidden,
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant>
      <D:privilege><D:read/></D:privilege>
				<D:privilege><D:unknown-privilege/></D:privilege>
    </D:grant>
  </D:ace>
</D:acl>`,
		},
		{
			name:       "known privilege contains nested element",
			wantStatus: http.StatusBadRequest,
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant>
      <D:privilege>
        <D:read>
          <D:write/>
        </D:read>
      </D:privilege>
    </D:grant>
  </D:ace>
</D:acl>`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			aclRepo := &fakeACLRepo{
				entries: []store.ACLEntry{{
					ResourcePath:  "/dav/addressbooks/5",
					PrincipalHref: "/dav/principals/9/",
					IsGrant:       true,
					Privilege:     "read",
				}},
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}

			req := httptest.NewRequest("ACL", "/dav/addressbooks/5/", strings.NewReader(tc.body))
			req = req.WithContext(auth.WithUser(req.Context(), owner))
			rr := httptest.NewRecorder()
			h.Acl(rr, req)

			if rr.Code != tc.wantStatus {
				t.Fatalf("expected ACL to reject invalid privilege with %d, got %d: %s", tc.wantStatus, rr.Code, rr.Body.String())
			}

			entries, err := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/5")
			if err != nil {
				t.Fatalf("ListByResource() error = %v", err)
			}
			if len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/9/" || entries[0].Privilege != "read" {
				t.Fatalf("expected invalid ACL request to leave stored entries unchanged, got %#v", entries)
			}
		})
	}
}

func TestACLRejectsInvalidACEs(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Shared Contacts"},
		},
	}

	tests := []struct {
		name string
		body string
	}{
		{
			name: "acl has character data",
			body: `<d:acl xmlns:d="DAV:">junk<d:ace><d:principal><d:all/></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "wrong ACL local name",
			body: `<d:not-acl xmlns:d="DAV:"><d:ace><d:principal><d:all/></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:not-acl>`,
		},
		{
			name: "wrong ACL namespace",
			body: `<x:acl xmlns:x="urn:not-dav" xmlns:d="DAV:"><d:ace><d:principal><d:all/></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></x:acl>`,
		},
		{
			name: "principal has character data",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal>junk<d:all/></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "principal href has nested content",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal><d:href>/dav/<d:all/>principals/2/</d:href></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "grant has character data",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal><d:all/></d:principal><d:grant>junk<d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "privilege has character data",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal><d:all/></d:principal><d:grant><d:privilege>junk<d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "principal property has character data",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal><d:property>junk<d:owner/></d:property></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "invert has character data",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:invert>junk<d:principal><d:all/></d:principal></d:invert><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "invert nested inside principal",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal><d:invert><d:principal><d:all/></d:principal></d:invert></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant></d:ace></d:acl>`,
		},
		{
			name: "inherited has character data",
			body: `<d:acl xmlns:d="DAV:"><d:ace><d:principal><d:all/></d:principal><d:grant><d:privilege><d:read/></d:privilege></d:grant><d:inherited>junk<d:href>/dav/calendars/</d:href></d:inherited></d:ace></d:acl>`,
		},
		{
			name: "unknown acl child",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:" xmlns:X="urn:example:unknown">
  <X:foo/>
</D:acl>`,
		},
		{
			name: "ace missing grant and deny",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
  </D:ace>
</D:acl>`,
		},
		{
			name: "ace has both grant and deny",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant>
      <D:privilege><D:read/></D:privilege>
    </D:grant>
    <D:deny>
      <D:privilege><D:write/></D:privilege>
    </D:deny>
  </D:ace>
</D:acl>`,
		},
		{
			name: "grant precedes principal",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:grant><D:privilege><D:read/></D:privilege></D:grant>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
  </D:ace>
</D:acl>`,
		},
		{
			name: "ace grant has no privileges",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant/>
  </D:ace>
</D:acl>`,
		},
		{
			name: "grant has unknown child",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:" xmlns:X="urn:example:unknown">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant>
      <D:privilege><D:read/></D:privilege>
      <X:foo/>
    </D:grant>
  </D:ace>
</D:acl>`,
		},
		{
			name: "deny has unknown child",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:" xmlns:X="urn:example:unknown">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:deny>
      <D:privilege><D:write/></D:privilege>
      <X:foo/>
    </D:deny>
  </D:ace>
</D:acl>`,
		},
		{
			name: "inherited has unknown child",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:" xmlns:X="urn:example:unknown">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant><D:privilege><D:read/></D:privilege></D:grant>
    <D:inherited><D:href>/dav/calendars/</D:href><X:foo/></D:inherited>
  </D:ace>
</D:acl>`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			aclRepo := &fakeACLRepo{
				entries: []store.ACLEntry{{
					ResourcePath:  "/dav/addressbooks/5",
					PrincipalHref: "/dav/principals/9/",
					IsGrant:       true,
					Privilege:     "read",
				}},
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}

			req := httptest.NewRequest("ACL", "/dav/addressbooks/5/", strings.NewReader(tc.body))
			req = req.WithContext(auth.WithUser(req.Context(), owner))
			rr := httptest.NewRecorder()
			h.Acl(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected ACL to reject invalid ACE with 400, got %d: %s", rr.Code, rr.Body.String())
			}

			entries, err := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/5")
			if err != nil {
				t.Fatalf("ListByResource() error = %v", err)
			}
			if len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/9/" || entries[0].Privilege != "read" {
				t.Fatalf("expected invalid ACL request to leave stored entries unchanged, got %#v", entries)
			}
		})
	}
}

func TestPropfindACLUsesSpecialPrincipalElements(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "DAV:authenticated", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "DAV:all", IsGrant: false, Privilege: "write"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:acl/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/addressbooks/5/")
	aces := resp.aces(t)
	if len(aces) != 3 {
		t.Fatalf("DAV:acl carries %d ACEs, want the protected owner ACE and one per stored entry", len(aces))
	}
	aces = aces[1:]

	// RFC 3744 §5.5.1: DAV:all and DAV:authenticated are principal elements in
	// their own right, so neither may be serialized as a DAV:href.
	want := []struct {
		principal xml.Name
		container xml.Name
		privilege xml.Name
	}{
		{principal: davQN("authenticated"), container: davQN("grant"), privilege: davQN("read")},
		{principal: davQN("all"), container: davQN("deny"), privilege: davQN("write")},
	}
	for i, tc := range want {
		if got := qnList(acePrincipals(t, aces[i])); got != qnString(tc.principal) {
			t.Errorf("ACE %d principal = %s, want %s", i, got, qnString(tc.principal))
		}
		if got := qnList(acePrivileges(t, aces[i], tc.container)); got != qnString(tc.privilege) {
			t.Errorf("ACE %d %s = %s, want %s", i, qnString(tc.container), got, qnString(tc.privilege))
		}
	}
}

func TestBuildACLPropFromEntriesSeparatesGrantAndDenyACEs(t *testing.T) {
	acl := buildACLPropFromEntries([]store.ACLEntry{
		{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "write"},
	})

	if len(acl.ACE) != 2 {
		t.Fatalf("expected separate ACEs for grant and deny, got %#v", acl.ACE)
	}
	if acl.ACE[0].Grant == nil || acl.ACE[0].Deny != nil {
		t.Fatalf("expected first ACE to contain only a grant, got %#v", acl.ACE[0])
	}
	if acl.ACE[1].Deny == nil || acl.ACE[1].Grant != nil {
		t.Fatalf("expected second ACE to contain only a deny, got %#v", acl.ACE[1])
	}
}

func TestCalendarCollectionACLControlsWriteOperations(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	icalData := buildCalendarObject(buildVEvent("event", "DTSTART:20240601T100000Z"))

	t.Run("read-only grant cannot create event", func(t *testing.T) {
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
		eventRepo := &fakeEventRepo{events: map[string]*store.Event{}}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			}},
		}}

		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("expected read-only delegate PUT to be forbidden, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("bind grant can create event", func(t *testing.T) {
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
		eventRepo := &fakeEventRepo{events: map[string]*store.Event{}}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
			}},
		}}

		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected bind grant to allow calendar PUT create, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("write-content grant can modify existing event", func(t *testing.T) {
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
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "OLD", ETag: "old-etag"},
			},
		}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
			}},
		}}

		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
		req.Header.Set("If-Match", `"old-etag"`)
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("expected write-content grant to allow calendar PUT update, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("object-level write-content grant can modify existing event without collection access", func(t *testing.T) {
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
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "OLD", ETag: "old-etag"},
			},
		}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
			}},
		}}

		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
		req.Header.Set("If-Match", `"old-etag"`)
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("expected object-level write-content grant to allow calendar PUT update, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("object-level write-content deny blocks existing event update despite collection grant", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{
			accessibleByUser: map[int64][]store.CalendarAccess{
				delegate.ID: {
					{
						Calendar:   store.Calendar{ID: 2, UserID: owner.ID, Name: "Work"},
						Shared:     true,
						Editor:     true,
						Privileges: store.CalendarPrivileges{Read: true, WriteContent: true},
					},
				},
			},
			calendars: map[int64]*store.Calendar{
				2: {ID: 2, UserID: owner.ID, Name: "Work"},
			},
		}
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "OLD", ETag: "old-etag"},
			},
		}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
				{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "write-content"},
			}},
		}}

		req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
		req.Header.Set("If-Match", `"old-etag"`)
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("expected object-level deny to block calendar PUT update, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("unbind grant can delete existing event", func(t *testing.T) {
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
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "ICAL", ETag: "current"},
			},
		}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
			}},
		}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
		req.Header.Set("If-Match", `"current"`)
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Delete(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("expected unbind grant to allow calendar DELETE, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("object-level unbind grant cannot replace parent collection privilege", func(t *testing.T) {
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
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "ICAL", ETag: "current"},
			},
		}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
			}},
		}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
		req.Header.Set("If-Match", `"current"`)
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Delete(rr, req)

		if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "<D:unbind/>") || !strings.Contains(rr.Body.String(), "/dav/calendars/2") {
			t.Fatalf("expected DELETE to require unbind on the parent collection, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("object-level unbind deny does not override parent collection grant", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{
			accessibleByUser: map[int64][]store.CalendarAccess{
				delegate.ID: {
					{
						Calendar:   store.Calendar{ID: 2, UserID: owner.ID, Name: "Work"},
						Shared:     true,
						Editor:     true,
						Privileges: store.CalendarPrivileges{Read: true, Unbind: true},
					},
				},
			},
			calendars: map[int64]*store.Calendar{
				2: {ID: 2, UserID: owner.ID, Name: "Work"},
			},
		}
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "ICAL", ETag: "current"},
			},
		}
		h := &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
				{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "unbind"},
			}},
		}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
		req.Header.Set("If-Match", `"current"`)
		req = req.WithContext(auth.WithUser(req.Context(), delegate))
		rr := httptest.NewRecorder()

		h.Delete(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("expected parent collection unbind grant to allow calendar DELETE, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}
