package dav

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// roundTripFixture is calendar 1, owned by user 1 with members event-1 to
// event-3, shared with user 2 by a collection ACL that member event-2's own
// ACL overrides with a deny of read. User 3 has no access.
type roundTripFixture struct {
	h         *DavServer
	calendars *fakeCalendarRepo
	acls      *pathRecordingACLRepo
}

// pathRecordingACLRepo records the paths of every batched ACL read, so a test
// can tell a read of the members' ACLs from one of the collection's alone.
type pathRecordingACLRepo struct {
	*fakeACLRepo
	batches [][]string
}

func (r *pathRecordingACLRepo) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	r.batches = append(r.batches, slices.Clone(paths))
	return r.fakeACLRepo.ListByResources(ctx, paths)
}

// memberReads counts the batched reads naming a member of calendar 1.
func (r *pathRecordingACLRepo) memberReads() int {
	n := 0
	for _, paths := range r.batches {
		if slices.ContainsFunc(paths, func(p string) bool { return strings.HasPrefix(p, roundTripCollection) }) {
			n++
		}
	}
	return n
}

const roundTripCollection = "/dav/calendars/1/"

var (
	roundTripOwner    = &store.User{ID: 1}
	roundTripSharee   = &store.User{ID: 2, PrimaryEmail: "sharee@example.com"}
	roundTripStranger = &store.User{ID: 3}
)

func newRoundTripFixture() *roundTripFixture {
	modified := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	calendar := store.Calendar{ID: 1, UserID: roundTripOwner.ID, Name: "Work", UpdatedAt: modified}
	calendars := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			roundTripOwner.ID: {{Calendar: calendar, Editor: true}},
			roundTripSharee.ID: {{
				Calendar:           calendar,
				Shared:             true,
				Privileges:         store.CalendarPrivileges{Read: true, ReadFreeBusy: true},
				PrivilegesResolved: true,
			}},
		},
		calendars: map[int64]*store.Calendar{1: &calendar},
	}
	tombstones := &fakeDeletedResourceRepo{}
	events := &fakeEventRepo{events: map[string]*store.Event{}, tombstones: tombstones}
	for i := 1; i <= 3; i++ {
		uid := fmt.Sprintf("event-%d", i)
		events.events["1:"+uid] = &store.Event{
			ID:           int64(i),
			CalendarID:   1,
			UID:          uid,
			ResourceName: uid,
			ETag:         "etag-" + uid,
			LastModified: modified,
			RawICAL:      buildCalendarObject(buildVEvent(uid, "DTSTART:20240101T000000Z", "DTEND:20240101T010000Z", "SUMMARY:x")),
		}
	}
	acls := &pathRecordingACLRepo{fakeACLRepo: &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/1/event-2", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
	}}}
	h := &DavServer{store: &store.Store{
		Calendars:        calendars,
		Events:           events,
		ACLEntries:       acls,
		DeletedResources: tombstones,
	}}
	return &roundTripFixture{h: h, calendars: calendars, acls: acls}
}

// memberListingRequests are the requests that decide read on a page of
// calendar members at once (authorizeMembers).
var memberListingRequests = []struct {
	name, method, depth, body string
	collectionListed          bool
}{
	{"PROPFIND Depth:1", "PROPFIND", "1", propfindSelectorBody(`<D:getetag/>`), true},
	{"calendar-query", "REPORT", "1", `<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop>` +
		`<C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter></C:calendar-query>`, false},
	{"calendar-multiget", "REPORT", "1", `<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop>` +
		`<D:href>/dav/calendars/1/event-1.ics</D:href><D:href>/dav/calendars/1/event-2.ics</D:href><D:href>/dav/calendars/1/event-3.ics</D:href></C:calendar-multiget>`, false},
	{"sync-collection", "REPORT", "1", `<D:sync-collection xmlns:D="DAV:"><D:sync-token/><D:sync-level>1</D:sync-level><D:prop><D:getetag/></D:prop></D:sync-collection>`, true},
}

// The owner holds every privilege on its calendar's members whatever their
// ACLs say, so deciding read on them reads none of their ACLs. (A PROPFIND
// still reads the collection's own ACL for DAV:inherited-acl-set.)
func TestOwnerMemberListingReadsNoMemberACLs(t *testing.T) {
	for _, tc := range memberListingRequests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRoundTripFixture()
			rr := serveDirectAs(f.h, roundTripOwner, tc.method, roundTripCollection, tc.depth, tc.body)

			want := []string{"/dav/calendars/1/event-1.ics", "/dav/calendars/1/event-2.ics", "/dav/calendars/1/event-3.ics"}
			if tc.collectionListed {
				want = append(want, roundTripCollection)
			}
			decodeMultistatus(t, rr).assertHrefs(t, want...)
			if n := f.acls.memberReads(); n != 0 || f.acls.listByResourceCalls != 0 {
				t.Errorf("owner %s read member ACLs: batched=%d single=%d, want none; batches: %v", tc.name, n, f.acls.listByResourceCalls, f.acls.batches)
			}
		})
	}
}

// A sharee's members are still decided by their own ACLs: event-2's deny
// hides it although the collection grants read.
func TestShareeMemberListingStillReadsMemberACLEntries(t *testing.T) {
	for _, tc := range memberListingRequests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRoundTripFixture()
			rr := serveDirectAs(f.h, roundTripSharee, tc.method, roundTripCollection, tc.depth, tc.body)

			ms := decodeMultistatus(t, rr)
			readable := []string{"/dav/calendars/1/event-1.ics", "/dav/calendars/1/event-3.ics"}
			switch {
			case tc.collectionListed:
				ms.assertHrefs(t, append(readable, roundTripCollection)...)
			case tc.name == "calendar-multiget":
				ms.assertHrefs(t, append(readable, "/dav/calendars/1/event-2.ics")...)
				if status := ms.responseForHref(t, "/dav/calendars/1/event-2.ics").Status; status == "" || status == "HTTP/1.1 200 OK" {
					t.Errorf("sharee multiget of denied event-2 answered %q, want a refusal", status)
				}
			default:
				ms.assertHrefs(t, readable...)
			}
			if f.acls.memberReads() == 0 {
				t.Errorf("sharee %s read no member ACLs; batches: %v", tc.name, f.acls.batches)
			}
		})
	}
}

// GetAccessible returns the calendar row with the access it resolves, so a
// request addressing the calendar by id does not read the row again.
func TestCalendarAddressedByIDReadsItsRowOnce(t *testing.T) {
	tests := []struct {
		name                 string
		user                 *store.User
		method, target, body string
		depth                string
		// noACLStore leaves the ACL guard of a write nothing to pin, so the
		// removal decision (calendarRemovalHolding) is the first to read the
		// calendar; with an ACL store the guard reads its owner by id first.
		noACLStore bool
		wantStatus int
	}{
		{"owner PROPFIND", roundTripOwner, "PROPFIND", roundTripCollection, propfindSelectorBody(`<D:getetag/><D:displayname/>`), "0", false, http.StatusMultiStatus},
		{"owner calendar-query", roundTripOwner, "REPORT", roundTripCollection, memberListingRequests[1].body, "1", false, http.StatusMultiStatus},
		{"owner GET", roundTripOwner, http.MethodGet, "/dav/calendars/1/event-1.ics", "", "", false, http.StatusOK},
		{"owner DELETE without an ACL store", roundTripOwner, http.MethodDelete, "/dav/calendars/1/event-1.ics", "", "", true, http.StatusNoContent},
		{"sharee PROPFIND", roundTripSharee, "PROPFIND", roundTripCollection, propfindSelectorBody(`<D:getetag/><D:displayname/>`), "0", false, http.StatusMultiStatus},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRoundTripFixture()
			if tc.noACLStore {
				f.h.store.ACLEntries = nil
			}
			rr := serveDirectAs(f.h, tc.user, tc.method, tc.target, tc.depth, tc.body)
			if rr.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body: %s", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if f.calendars.getByIDCalls != 0 {
				t.Errorf("%s read calendar 1 by id %d times after GetAccessible returned it, want 0", tc.name, f.calendars.getByIDCalls)
			}
		})
	}
}

// Without access GetAccessible returns nothing, and the calendar row is read
// on its own to decide the refusal as before.
func TestCalendarAddressedByIDWithoutAccessStillReadsItsRow(t *testing.T) {
	f := newRoundTripFixture()
	rr := serveDirectAs(f.h, roundTripStranger, "PROPFIND", roundTripCollection, "0", propfindSelectorBody(`<D:getetag/>`))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body: %s", rr.Code, rr.Body.String())
	}
	if f.calendars.getByIDCalls == 0 {
		t.Error("a calendar the requester cannot access was refused without reading its row")
	}
}

// The owner's member decisions without the ACL read are the ones the entries
// it skips would give: every privilege on an addressable member, even one
// whose ACL denies the owner everything, and memberAccessUnaddressable for a
// member served at no URL.
func TestOwnerMemberDecisionsWithoutACLReadMatchPrefetchedOnes(t *testing.T) {
	owner := &store.User{ID: 9}
	const collectionPath = "/dav/calendars/2"
	names := []string{"plain", "denied", "x/../../5"}
	acls := &fakeACLRepo{entries: []store.ACLEntry{
		{ID: 1, ResourcePath: collectionPath, PrincipalHref: "DAV:all", IsGrant: false, Privilege: "all"},
		{ID: 2, ResourcePath: collectionPath + "/denied", PrincipalHref: "/dav/principals/9/", IsGrant: false, Privilege: "all"},
		{ID: 3, ResourcePath: collectionPath + "/x/../../5", PrincipalHref: "/dav/principals/9/", IsGrant: true, Privilege: "all"},
	}}
	h := &DavServer{store: &store.Store{ACLEntries: acls}}
	prefetched, err := h.prefetchMemberACLEntries(context.Background(), owner, collectionPath, names)
	if err != nil {
		t.Fatal(err)
	}
	reference := newBatchedObjectACLDecider(owner, owner.ID, collectionPath, prefetched)
	acls.listByResourcesCalls = 0

	policies := map[string]memberPolicy{
		"calendar":     calendarMemberPolicy(&store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: owner.ID}}),
		"address book": addressBookMemberPolicy,
	}
	for policyName, policy := range policies {
		for _, privilege := range acl.CalendarPrivilegeNames {
			got, err := authorizeMembers(context.Background(), h, owner, owner.ID, collectionPath, names, func(name string) string { return name }, policy, privilege)
			if err != nil {
				t.Fatal(err)
			}
			for i, name := range names {
				want := memberAccessGranted
				if !addressableMemberName(name) {
					want = memberAccessUnaddressable
				}
				if reference := reference.member(policy, name, privilege); reference != want {
					t.Fatalf("%s %s on %q from the prefetched entries = %v, want %v", policyName, privilege, name, reference, want)
				}
				if got[i] != want {
					t.Errorf("%s %s on %q = %v, want %v", policyName, privilege, name, got[i], want)
				}
			}
		}
	}
	if acls.listByResourcesCalls != 0 {
		t.Errorf("owner member decisions read ACL entries %d times, want 0", acls.listByResourcesCalls)
	}
}
