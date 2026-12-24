package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// roundTripFixture is calendar 1, owned by user 1 with members event-1 to
// event-3, shared with user 2 by a collection ACL that member event-2's own
// ACL overrides with a deny of read, and with user 4 by one granting read and
// write. User 3 has no access.
type roundTripFixture struct {
	h         *DavServer
	calendars *fakeCalendarRepo
	access    *accessCountingCalendarRepo
	events    *fakeEventRepo
	acls      *pathRecordingACLRepo
}

// accessCountingCalendarRepo counts the GetAccessible reads, each of which
// reads the calendar row as GetByID does, and how many ACL reads preceded each.
type accessCountingCalendarRepo struct {
	*fakeCalendarRepo
	acls       *pathRecordingACLRepo
	aclReadsAt []int
}

func (r *accessCountingCalendarRepo) GetAccessible(ctx context.Context, calendarID, userID int64) (*store.CalendarAccess, error) {
	r.aclReadsAt = append(r.aclReadsAt, len(r.acls.batches))
	return r.fakeCalendarRepo.GetAccessible(ctx, calendarID, userID)
}

// calendarRowReads counts the reads of calendar 1's row, alone or with an access.
func (f *roundTripFixture) calendarRowReads() int {
	return f.calendars.getByIDCalls + len(f.access.aclReadsAt)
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

func (r *pathRecordingACLRepo) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	return leadingACLEntries(ctx, r.ListByResources, paths, maxEntries)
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
	roundTripEditor   = &store.User{ID: 4, PrimaryEmail: "editor@example.com"}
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
			roundTripEditor.ID: {{
				Calendar: calendar,
				Shared:   true,
				Privileges: store.CalendarPrivileges{
					Read: true, ReadFreeBusy: true, Write: true, WriteContent: true, WriteProperties: true, Bind: true, Unbind: true,
				},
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
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/4/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/4/", IsGrant: true, Privilege: "write"},
	}}}
	access := &accessCountingCalendarRepo{fakeCalendarRepo: calendars, acls: acls}
	h := &DavServer{store: &store.Store{
		Calendars:        access,
		Events:           events,
		ACLEntries:       acls,
		DeletedResources: tombstones,
	}}
	return &roundTripFixture{h: h, calendars: calendars, access: access, events: events, acls: acls}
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
// ACLs say, so deciding read on them reads none of their ACLs.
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
		// calendar (TestCalendarMemberWriteReadsCalendarRowOnceForOwner covers
		// a write guarded by an ACL store).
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

// A write to a member of a calendar addressed by id reads the calendar row
// once for its owner: the ACL guard reads the row to find the owner, and the
// owner's stored access, which GetAccessible derives from that row alone, is
// taken from it rather than read again. Anyone else's access depends on the
// ACL and is still read after the guard has pinned the entries, so the
// decision is never older than the entries the store re-checks. Every
// requester is answered as before.
func TestCalendarMemberWriteReadsCalendarRowOnceForOwner(t *testing.T) {
	updated := buildCalendarObject(buildVEvent("event-1", "DTSTART:20240102T000000Z", "DTEND:20240102T010000Z", "SUMMARY:y"))
	created := buildCalendarObject(buildVEvent("event-9", "DTSTART:20240102T000000Z", "DTEND:20240102T010000Z", "SUMMARY:y"))
	const member = roundTripCollection + "event-1.ics"
	tests := []struct {
		name                 string
		user                 *store.User
		method, target, body string
		wantStatus           int
		wantRowReads         int
	}{
		{"owner PUT create", roundTripOwner, http.MethodPut, roundTripCollection + "event-9.ics", created, http.StatusCreated, 1},
		{"owner PUT update", roundTripOwner, http.MethodPut, member, updated, http.StatusNoContent, 1},
		{"owner DELETE", roundTripOwner, http.MethodDelete, member, "", http.StatusNoContent, 1},
		{"editor PUT create", roundTripEditor, http.MethodPut, roundTripCollection + "event-9.ics", created, http.StatusCreated, 2},
		{"editor PUT update", roundTripEditor, http.MethodPut, member, updated, http.StatusNoContent, 2},
		{"editor DELETE", roundTripEditor, http.MethodDelete, member, "", http.StatusNoContent, 2},
		{"reader PUT update", roundTripSharee, http.MethodPut, member, updated, http.StatusForbidden, 2},
		{"reader DELETE", roundTripSharee, http.MethodDelete, member, "", http.StatusForbidden, 2},
		{"stranger PUT update", roundTripStranger, http.MethodPut, member, updated, http.StatusForbidden, 2},
		{"stranger DELETE", roundTripStranger, http.MethodDelete, member, "", http.StatusNotFound, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRoundTripFixture()
			var rr *httptest.ResponseRecorder
			if tc.method == http.MethodPut {
				rr = putResource(f.h, tc.user, tc.target, tc.body, nil)
			} else {
				rr = serveDirectAs(f.h, tc.user, tc.method, tc.target, "", "")
			}
			if rr.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body: %s", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if got := f.calendarRowReads(); got != tc.wantRowReads {
				t.Errorf("read calendar 1's row %d times (GetByID %d, GetAccessible %d), want %d",
					got, f.calendars.getByIDCalls, len(f.access.aclReadsAt), tc.wantRowReads)
			}
			if tc.user == roundTripOwner {
				return
			}
			if reads := f.access.aclReadsAt; len(reads) == 0 || reads[len(reads)-1] == 0 {
				t.Errorf("%s decided on a stored access read before any ACL entries (ACL reads before each access read: %v)", tc.name, reads)
			}
		})
	}
}

// A PUT retried after the store found its target changed reads the calendar
// again for the retry, once for the owner, as the retry drops what the
// request read.
func TestRetriedCalendarPutReadsCalendarRowOncePerAttempt(t *testing.T) {
	f := newRoundTripFixture()
	current := *f.events.events["1:event-1"]
	changed := current
	changed.ETag = "etag-changed"
	// The store's own read on the first attempt finds the target changed.
	f.events.resourceLookupSequence = []*store.Event{&changed}
	updated := buildCalendarObject(buildVEvent("event-1", "DTSTART:20240102T000000Z", "DTEND:20240102T010000Z", "SUMMARY:y"))

	rr := putResource(f.h, roundTripOwner, roundTripCollection+"event-1.ics", updated, nil)
	if rr.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204; body: %s", rr.Code, rr.Body.String())
	}
	if f.events.metadataLookupCount != 2 || f.events.resourceLookupCount != 2 {
		t.Fatalf("PUT read its target %d times in the handler and %d in the store, want 2 and 2: the store's check on the first attempt must have failed",
			f.events.metadataLookupCount, f.events.resourceLookupCount)
	}
	if got := f.calendarRowReads(); got != 2 {
		t.Errorf("two attempts read calendar 1's row %d times (GetByID %d, GetAccessible %d), want 2", got, f.calendars.getByIDCalls, len(f.access.aclReadsAt))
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
