package dav

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// aclPathReadCounter counts, per path, the ACL reads that load a path's whole
// ACL: the reads the request's ACL cache holds the answers of.
type aclPathReadCounter struct {
	*fakeACLRepo
	reads map[string]int
}

func newACLPathReadCounter(entries []store.ACLEntry) *aclPathReadCounter {
	return &aclPathReadCounter{fakeACLRepo: &fakeACLRepo{entries: entries}, reads: map[string]int{}}
}

func (r *aclPathReadCounter) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	for _, resourcePath := range paths {
		r.reads[resourcePath]++
	}
	return r.fakeACLRepo.ListByResources(ctx, paths)
}

func (r *aclPathReadCounter) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	return leadingACLEntries(ctx, r.ListByResources, paths, maxEntries)
}

// rereadPaths lists the paths read more than once, with their read counts.
func (r *aclPathReadCounter) rereadPaths() map[string]int {
	reread := map[string]int{}
	for resourcePath, n := range r.reads {
		if n > 1 {
			reread[resourcePath] = n
		}
	}
	return reread
}

const aclPrefetchSharee = int64(2)

// aclPrefetchServer serves user 2 a calendar of its own, 20, and calendars 11
// to 16 of user 1 shared with it: the odd ones for reading, the even ones for
// writing as well. Calendar 12 holds the members aclPrefetchMembers lists,
// some with entries of their own. User 2 may read the principals of users 1
// and 3 as well as its own.
func aclPrefetchServer() (*DavServer, *aclPathReadCounter) {
	calendars := map[int64]*store.Calendar{20: {ID: 20, UserID: aclPrefetchSharee, Name: "Own"}}
	accessible := []store.CalendarAccess{{Calendar: *calendars[20], Editor: true}}
	var entries []store.ACLEntry
	for id := int64(11); id <= 16; id++ {
		calendar := store.Calendar{ID: id, UserID: 1, Name: fmt.Sprintf("Shared %d", id)}
		calendars[id] = &calendar
		collection := fmt.Sprintf("/dav/calendars/%d", id)
		privileges := store.CalendarPrivileges{Read: true, ReadFreeBusy: true}
		entries = append(entries, delegateACE(collection, "read", true), delegateACE(collection, "read-free-busy", true))
		if id%2 == 0 {
			privileges = store.FullCalendarPrivileges()
			entries = append(entries, delegateACE(collection, "write", true))
		}
		accessible = append(accessible, store.CalendarAccess{Calendar: calendar, OwnerEmail: "owner@example.com", Shared: true, Editor: id%2 == 0, Privileges: privileges, PrivilegesResolved: true})
	}
	events := map[string]*store.Event{}
	for _, member := range aclPrefetchMembers {
		events["12:"+member.uid] = &store.Event{CalendarID: 12, UID: member.uid, ResourceName: member.resourceName, RawICAL: buildCalendarObject(buildVEvent(member.uid)), ETag: "etag-" + member.uid}
		if member.ace != nil {
			entries = append(entries, *member.ace)
		}
	}
	entries = append(entries, delegateACE("/dav/calendars/12/b.ics", "read", false),
		principalReadGrant(1, "DAV:authenticated", 0), principalReadGrant(3, "/dav/principals/2/", 0))
	acls := newACLPathReadCounter(entries)
	h := NewDavServer(Options{Store: &store.Store{
		Users: newPrincipalSearchUserRepo(
			store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"},
			store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"},
			store.User{ID: 3, PrimaryEmail: "third@example.com", FullName: "Third"},
			store.User{ID: 4, PrimaryEmail: "hidden@example.com", FullName: "Hidden"},
		),
		Calendars:  &fakeCalendarRepo{calendars: calendars, accessibleByUser: map[int64][]store.CalendarAccess{aclPrefetchSharee: accessible}},
		Events:     &fakeEventRepo{events: events},
		ACLEntries: acls,
	}})
	return h, acls
}

// aclPrefetchMember is a member of calendar 12 and the entry, if any, stored
// at its path.
type aclPrefetchMember struct {
	uid, resourceName string
	ace               *store.ACLEntry
}

func aclPrefetchMemberACE(resourceName, privilege string, grant bool) *store.ACLEntry {
	ace := delegateACE("/dav/calendars/12/"+resourceName, privilege, grant)
	return &ace
}

// aclPrefetchMembers are calendar 12's members: one with no entry of its own,
// one its entry denies user 2 read, and ones whose entries grant it more than
// the collection does under a plain name, a name its href escapes, a name
// holding the extension, and the UID of a legacy row stored with no name. The
// last is served at no URL, its name cleaning to a's path, and its entry,
// stored under the uncleaned path, denies what a's grants.
var aclPrefetchMembers = []aclPrefetchMember{
	{uid: "a", resourceName: "a"},
	{uid: "b", resourceName: "b", ace: aclPrefetchMemberACE("b", "read", false)},
	{uid: "c", resourceName: "c", ace: aclPrefetchMemberACE("c", "write", true)},
	{uid: "spaced", resourceName: "with space", ace: aclPrefetchMemberACE("with space", "write", true)},
	{uid: "d", resourceName: "d.ics", ace: aclPrefetchMemberACE("d.ics", "write-content", true)},
	{uid: "legacy-uid", ace: aclPrefetchMemberACE("legacy-uid", "write", true)},
	{uid: "unaddressable", resourceName: "team/../a", ace: aclPrefetchMemberACE("team/../a", "read", false)},
}

type aclPrefetchRequest struct {
	name, method, target, depth, body string
}

func propfindOf(props string) string {
	return `<D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop>` + props + `</D:prop></D:propfind>`
}

// multigetOf is a calendar-multiget of calendar 12's addressable events for
// props.
func multigetOf(props string) string {
	return `<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop>` + props + `</D:prop>` +
		`<D:href>/dav/calendars/12/a.ics</D:href><D:href>/dav/calendars/12/b.ics</D:href><D:href>/dav/calendars/12/c.ics</D:href>` +
		`<D:href>/dav/calendars/12/with%20space.ics</D:href><D:href>/dav/calendars/12/d.ics.ics</D:href><D:href>/dav/calendars/12/legacy-uid.ics</D:href>` +
		`</C:calendar-multiget>`
}

var aclPrefetchRequests = func() []aclPrefetchRequest {
	selections := []struct{ name, body string }{
		{"names", propfindOf(`<D:displayname/><D:resourcetype/><D:owner/>`)},
		{"privileges", propfindOf(`<D:current-user-privilege-set/>`)},
		{"acl", propfindOf(`<D:acl/><D:current-user-privilege-set/><D:inherited-acl-set/>`)},
		{"allprop", `<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`},
	}
	var requests []aclPrefetchRequest
	for _, target := range []struct{ name, path string }{{"home", "/dav/calendars/"}, {"shared calendar", "/dav/calendars/12/"}} {
		for _, selection := range selections {
			requests = append(requests, aclPrefetchRequest{
				name: target.name + " Depth:1 " + selection.name, method: "PROPFIND", target: target.path, depth: "1", body: selection.body,
			})
		}
	}
	requests = append(requests,
		aclPrefetchRequest{name: "multiget etag", method: "REPORT", target: "/dav/calendars/12/", body: multigetOf(`<D:getetag/>`)},
		aclPrefetchRequest{name: "multiget privileges", method: "REPORT", target: "/dav/calendars/12/",
			body: multigetOf(`<D:getetag/><D:current-user-privilege-set/><D:acl/>`)},
		aclPrefetchRequest{name: "principal search acl", method: "REPORT", target: "/dav/principals/", body: principalSearchRequestBody("anyof", `<d:displayname/><d:acl/><d:current-user-privilege-set/>`,
			principalSearchTerm{searchDisplayName, "e"}, principalSearchTerm{searchEmail, "example"})},
	)
	return requests
}()

// TestDecorationReadsEachACLPathOnce holds a request to one read of each
// ACL path, however many of its answers name or inherit it, whatever
// properties it asks for, and whether the members' ACLs were read for the
// batched decision on them (memberACLDecider) or for their decoration.
func TestDecorationReadsEachACLPathOnce(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	for _, request := range aclPrefetchRequests {
		t.Run(request.name, func(t *testing.T) {
			h, acls := aclPrefetchServer()

			rr := serveDirectAs(h, sharee, request.method, request.target, request.depth, request.body)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			if reread := acls.rereadPaths(); len(reread) != 0 {
				t.Errorf("ACL paths read more than once: %v (all reads: %v)", reread, acls.reads)
			}
		})
	}
}

// TestCalendarHomeListingReadsSharedCalendarsInOneQuery holds a sharee's
// PROPFIND Depth: 1 of its calendar home to as many ACL queries with two
// calendars shared with it as with six, and to no single-calendar access
// resolution (GetAccessible) besides the listing (ListAccessible) that found
// them, whatever properties it asks for.
func TestCalendarHomeListingReadsSharedCalendarsInOneQuery(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	// serve answers the request listing the sharee's own calendar and the
	// first shared of the six calendars aclPrefetchServer shares with it.
	serve := func(t *testing.T, request aclPrefetchRequest, shared int) (aclQueries int, reads map[string]int) {
		t.Helper()
		h, counter := aclPrefetchServer()
		fake := h.store.Calendars.(*fakeCalendarRepo)
		fake.accessibleByUser[aclPrefetchSharee] = fake.accessibleByUser[aclPrefetchSharee][:1+shared]
		acls := &aclPathCountingRepo{ACLRepository: counter}
		calendars := &calendarAccessCountingRepo{CalendarRepository: fake}
		h.store.ACLEntries, h.store.Calendars = acls, calendars

		rr := serveDirectAs(h, sharee, request.method, request.target, request.depth, request.body)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
		}
		if calendars.getAccessible != 0 {
			t.Errorf("%d shared: GetAccessible calls = %d, want 0 after ListAccessible", shared, calendars.getAccessible)
		}
		return acls.queries, counter.reads
	}
	for _, request := range aclPrefetchRequests {
		if request.target != "/dav/calendars/" {
			continue
		}
		t.Run(request.name, func(t *testing.T) {
			few, fewReads := serve(t, request, 2)
			many, manyReads := serve(t, request, 6)
			if few != many {
				t.Errorf("ACL queries = %d with 2 shared calendars (%v), %d with 6 (%v); want as many", few, fewReads, many, manyReads)
			}
		})
	}
}

const aclPrefetchGoldenPath = "testdata/propfind_acl_prefetch_golden.json"

// TestDecorationAnswersMatchGolden holds every answer of
// TestDecorationReadsEachACLPathOnce to the one recorded while decoration
// read every ACL path of its answers again. The birthday collection's
// version names the year it is generated in, so its tokens are recorded as
// placeholders. CALCARD_UPDATE_GOLDEN=1 records the current answers instead.
func TestDecorationAnswersMatchGolden(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	got := map[string]string{}
	for _, request := range aclPrefetchRequests {
		h, _ := aclPrefetchServer()
		state, err := h.readBirthdayCollectionState(t.Context(), sharee.ID)
		if err != nil {
			t.Fatal(err)
		}
		rr := serveDirectAs(h, sharee, request.method, request.target, request.depth, request.body)
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("%s: status = %d, want 207: %s", request.name, rr.Code, rr.Body.String())
		}
		got[request.name] = birthdayTokensYearless(rr.Body.String(), state)
	}

	if os.Getenv("CALCARD_UPDATE_GOLDEN") == "1" {
		var encoded bytes.Buffer
		encoder := json.NewEncoder(&encoded)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(got); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(aclPrefetchGoldenPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(aclPrefetchGoldenPath, encoded.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(aclPrefetchGoldenPath)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]string
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))) {
		t.Errorf("answers %v, golden holds %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
	}
	for name, body := range got {
		if body != want[name] {
			t.Errorf("%s answered\n%s\nwant\n%s", name, body, want[name])
		}
	}
}

// birthdayTokensYearless replaces the birthday collection's sync token and
// ctag for state with placeholders, leaving every other year in body alone.
func birthdayTokensYearless(body string, state birthdayCollectionState) string {
	return strings.NewReplacer(state.syncToken(), "SYNC-TOKEN", state.tag(), "CTAG").Replace(body)
}

// The golden comparison holds across generation years but still catches a
// changed privilege.
func TestDecorationGoldenNormalizationIgnoresOnlyGenerationYear(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	h, _ := aclPrefetchServer()
	state, err := h.readBirthdayCollectionState(t.Context(), sharee.ID)
	if err != nil {
		t.Fatal(err)
	}
	rr := serveDirectAs(h, sharee, "PROPFIND", "/dav/calendars/", "1", "")
	body := rr.Body.String()
	if !strings.Contains(body, state.tag()) {
		t.Fatalf("answer carries no birthday ctag %q: %s", state.tag(), body)
	}
	nextYear := state
	nextYear.year++
	nextBody := strings.NewReplacer(state.syncToken(), nextYear.syncToken(), state.tag(), nextYear.tag()).Replace(body)
	if nextBody == body {
		t.Fatal("next year's tokens left the answer unchanged")
	}
	want := birthdayTokensYearless(body, state)
	if got := birthdayTokensYearless(nextBody, nextYear); got != want {
		t.Errorf("answer generated a year later normalizes to\n%s\nwant\n%s", got, want)
	}
	const privilege = "<cal:read-free-busy></cal:read-free-busy>"
	if !strings.Contains(body, privilege) {
		t.Fatalf("answer carries no %s: %s", privilege, body)
	}
	changed := strings.Replace(body, privilege, "", 1)
	if birthdayTokensYearless(changed, state) == want {
		t.Error("a dropped privilege normalizes to the same answer")
	}
}

// TestPropfindACLPrefetchReadsAgainAfterInvalidation holds the prefetch to
// the request's ACL cache: a path already read is not read again, and one
// whose entries a write dropped from the cache is, so decoration after the
// write sees the entries it stored.
func TestPropfindACLPrefetchReadsAgainAfterInvalidation(t *testing.T) {
	h, acls := aclPrefetchServer()
	sharee := &store.User{ID: aclPrefetchSharee}
	ctx := withDAVRequestState(context.Background())
	responses := []response{{Href: "/dav/calendars/11/"}, {Href: "/dav/calendars/12/"}}
	cached := func(resourcePath string) []store.ACLEntry {
		entries, _ := aclEntryCacheFromContext(ctx).get(resourcePath)
		return entries
	}

	if err := h.prefetchPropfindACLEntries(ctx, sharee, responses); err != nil {
		t.Fatal(err)
	}
	if err := h.prefetchPropfindACLEntries(ctx, sharee, responses); err != nil {
		t.Fatal(err)
	}
	if acls.reads["/dav/calendars/11"] != 1 || acls.reads["/dav/calendars/12"] != 1 {
		t.Fatalf("reads = %v, want each calendar's ACL read once", acls.reads)
	}

	if err := acls.SetACL(ctx, "/dav/calendars/11", []store.ACLEntry{delegateACE("/dav/calendars/11", "write", true)}); err != nil {
		t.Fatal(err)
	}
	invalidateDAVRequestState(ctx)
	if err := h.prefetchPropfindACLEntries(ctx, sharee, responses); err != nil {
		t.Fatal(err)
	}

	if acls.reads["/dav/calendars/11"] != 2 {
		t.Errorf("reads after invalidation = %v, want calendar 11's ACL read again", acls.reads)
	}
	if got := cached("/dav/calendars/11"); len(got) != 1 || got[0].Privilege != "write" {
		t.Errorf("cached ACL of calendar 11 = %+v, want the written write grant", got)
	}
	if got := cached("/dav/calendars/12"); len(got) != 3 || !strings.HasPrefix(got[0].ResourcePath, "/dav/calendars/12") {
		t.Errorf("cached ACL of calendar 12 = %+v, want its three entries", got)
	}
}
