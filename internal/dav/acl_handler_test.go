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

// assertACLRejectedLeavesEntriesUnchanged sends body as an ACL request against an
// address book whose only entry grants read to principal 9, and fails unless
// the request is answered with wantStatus and that entry is still the only one.
func assertACLRejectedLeavesEntriesUnchanged(t *testing.T, body string, wantStatus int) {
	t.Helper()
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Shared Contacts"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{{
			ResourcePath:  "/dav/addressbooks/5",
			PrincipalHref: "/dav/principals/9/",
			IsGrant:       true,
			Privilege:     "read",
		}},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}

	req := httptest.NewRequest("ACL", "/dav/addressbooks/5/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), owner))
	rr := httptest.NewRecorder()
	h.Acl(rr, req)

	if rr.Code != wantStatus {
		t.Fatalf("expected ACL to reject invalid privilege with %d, got %d: %s", wantStatus, rr.Code, rr.Body.String())
	}

	entries, err := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/5")
	if err != nil {
		t.Fatalf("ListByResource() error = %v", err)
	}
	if len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/9/" || entries[0].Privilege != "read" {
		t.Fatalf("expected invalid ACL request to leave stored entries unchanged, got %#v", entries)
	}
}

func TestACLRejectsInvalidPrivileges(t *testing.T) {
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
			assertACLRejectedLeavesEntriesUnchanged(t, tc.body, tc.wantStatus)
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

func TestACLCanonicalizesAddressBookAliases(t *testing.T) {
	t.Run("acl alias grants apply to canonical path", func(t *testing.T) {
		owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		reader := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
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
		aclRepo := &fakeACLRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant><D:privilege><D:read/></D:privilege></D:grant>
  </D:ace>
</D:acl>`

		aclReq := httptest.NewRequest("ACL", "/dav/addressbooks/Contacts/", strings.NewReader(body))
		aclReq = aclReq.WithContext(auth.WithUser(aclReq.Context(), owner))
		aclRR := httptest.NewRecorder()
		h.Acl(aclRR, aclReq)

		if aclRR.Code != http.StatusOK {
			t.Fatalf("expected ACL to succeed, got %d: %s", aclRR.Code, aclRR.Body.String())
		}
		entries, err := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/5")
		if err != nil {
			t.Fatalf("ListByResource() error = %v", err)
		}
		if len(entries) != 1 {
			t.Fatalf("expected ACL to be stored on canonical path, got %#v", entries)
		}

		getRR := serveDirectAs(h.Get, reader, http.MethodGet, "/dav/addressbooks/5/alice.vcf", "", "")

		if getRR.Code != http.StatusOK {
			t.Fatalf("expected canonical GET to honor alias ACL grant, got %d: %s", getRR.Code, getRR.Body.String())
		}
	})
}

type calendarACLWriteCase struct {
	name string
	// shared, when set, makes the delegate a sharee of the calendar with these
	// privileges; otherwise the delegate has no share and only the ACL entries
	// can authorize it.
	shared     *store.CalendarPrivileges
	existing   *store.Event
	acl        []store.ACLEntry
	method     string
	wantStatus int
	wantBody   []string
	why        string
}

func calendarACLWriteCases() []calendarACLWriteCase {
	oldEvent := func() *store.Event {
		return &store.Event{CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "OLD", ETag: "old-etag"}
	}
	currentEvent := func() *store.Event {
		return &store.Event{CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "ICAL", ETag: "current"}
	}
	return []calendarACLWriteCase{
		{
			name:       "read-only grant cannot create event",
			acl:        []store.ACLEntry{delegateACE("/dav/calendars/2", "read", true)},
			method:     http.MethodPut,
			wantStatus: http.StatusForbidden,
			why:        "read-only delegate PUT to be forbidden",
		},
		{
			name: "bind grant can create event",
			acl: []store.ACLEntry{
				delegateACE("/dav/calendars/2", "read", true),
				delegateACE("/dav/calendars/2", "bind", true),
			},
			method:     http.MethodPut,
			wantStatus: http.StatusCreated,
			why:        "bind grant to allow calendar PUT create",
		},
		{
			name:     "write-content grant can modify existing event",
			existing: oldEvent(),
			acl: []store.ACLEntry{
				delegateACE("/dav/calendars/2", "read", true),
				delegateACE("/dav/calendars/2", "write-content", true),
			},
			method:     http.MethodPut,
			wantStatus: http.StatusNoContent,
			why:        "write-content grant to allow calendar PUT update",
		},
		{
			name:       "object-level write-content grant can modify existing event without collection access",
			existing:   oldEvent(),
			acl:        []store.ACLEntry{delegateACE("/dav/calendars/2/event", "write-content", true)},
			method:     http.MethodPut,
			wantStatus: http.StatusNoContent,
			why:        "object-level write-content grant to allow calendar PUT update",
		},
		{
			name:     "object-level write-content deny blocks existing event update despite collection grant",
			shared:   &store.CalendarPrivileges{Read: true, WriteContent: true},
			existing: oldEvent(),
			acl: []store.ACLEntry{
				delegateACE("/dav/calendars/2", "read", true),
				delegateACE("/dav/calendars/2", "write-content", true),
				delegateACE("/dav/calendars/2/event", "write-content", false),
			},
			method:     http.MethodPut,
			wantStatus: http.StatusForbidden,
			why:        "object-level deny to block calendar PUT update",
		},
		{
			name:     "unbind grant can delete existing event",
			existing: currentEvent(),
			acl: []store.ACLEntry{
				delegateACE("/dav/calendars/2", "read", true),
				delegateACE("/dav/calendars/2", "unbind", true),
			},
			method:     http.MethodDelete,
			wantStatus: http.StatusNoContent,
			why:        "unbind grant to allow calendar DELETE",
		},
		{
			name:       "object-level unbind grant cannot replace parent collection privilege",
			existing:   currentEvent(),
			acl:        []store.ACLEntry{delegateACE("/dav/calendars/2/event", "unbind", true)},
			method:     http.MethodDelete,
			wantStatus: http.StatusForbidden,
			wantBody:   []string{"<D:unbind/>", "/dav/calendars/2"},
			why:        "DELETE to require unbind on the parent collection",
		},
		{
			name:     "object-level unbind deny does not override parent collection grant",
			shared:   &store.CalendarPrivileges{Read: true, Unbind: true},
			existing: currentEvent(),
			acl: []store.ACLEntry{
				delegateACE("/dav/calendars/2", "read", true),
				delegateACE("/dav/calendars/2", "unbind", true),
				delegateACE("/dav/calendars/2/event", "unbind", false),
			},
			method:     http.MethodDelete,
			wantStatus: http.StatusNoContent,
			why:        "parent collection unbind grant to allow calendar DELETE",
		},
	}
}

func (tc calendarACLWriteCase) serve(owner, delegate *store.User) *httptest.ResponseRecorder {
	calendar := store.Calendar{ID: 2, UserID: owner.ID, Name: "Work"}
	access := store.CalendarAccess{Calendar: calendar, Editor: true}
	accessUser := owner
	if tc.shared != nil {
		access.Shared = true
		access.Privileges = *tc.shared
		accessUser = delegate
	}
	events := map[string]*store.Event{}
	if tc.existing != nil {
		events["2:event"] = tc.existing
	}
	h := &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{
			accessibleByUser: map[int64][]store.CalendarAccess{accessUser.ID: {access}},
			calendars:        map[int64]*store.Calendar{2: &calendar},
		},
		Events:     &fakeEventRepo{events: events},
		ACLEntries: &fakeACLRepo{entries: tc.acl},
	}}

	rr := httptest.NewRecorder()
	if tc.method == http.MethodDelete {
		req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
		req.Header.Set("If-Match", `"current"`)
		h.Delete(rr, req.WithContext(auth.WithUser(req.Context(), delegate)))
		return rr
	}
	icalData := buildCalendarObject(buildVEvent("event", "DTSTART:20240601T100000Z"))
	req := newCalendarPutRequest("/dav/calendars/2/event.ics", strings.NewReader(icalData))
	if tc.existing != nil {
		req.Header.Set("If-Match", `"old-etag"`)
	}
	h.Put(rr, req.WithContext(auth.WithUser(req.Context(), delegate)))
	return rr
}

func TestCalendarCollectionACLControlsWriteOperations(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}

	for _, tc := range calendarACLWriteCases() {
		t.Run(tc.name, func(t *testing.T) {
			rr := tc.serve(owner, delegate)

			if rr.Code != tc.wantStatus {
				t.Fatalf("expected %s, got %d: %s", tc.why, rr.Code, rr.Body.String())
			}
			for _, want := range tc.wantBody {
				if !strings.Contains(rr.Body.String(), want) {
					t.Fatalf("expected %s, response lacks %q: %s", tc.why, want, rr.Body.String())
				}
			}
		})
	}
}
