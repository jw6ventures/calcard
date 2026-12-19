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
// writing as well. Calendar 12 holds events a and b, b denying user 2 read.
// User 2 may read the principals of users 1 and 3 as well as its own.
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
	entries = append(entries, delegateACE("/dav/calendars/12/b.ics", "read", false),
		principalReadGrant(1, "DAV:authenticated", 0), principalReadGrant(3, "/dav/principals/2/", 0))
	acls := newACLPathReadCounter(entries)
	events := map[string]*store.Event{}
	for _, uid := range []string{"a", "b"} {
		events["12:"+uid] = &store.Event{CalendarID: 12, UID: uid, ResourceName: uid, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: "etag-" + uid}
	}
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

type aclPrefetchRequest struct {
	name, method, target, depth, body string
	// membersDecidedInBatch marks a request over calendar 12's members, which
	// the walk authorizes through memberACLDecider: its read of the
	// collection's and members' ACLs does not fill the request's ACL cache,
	// so decoration reads the members' ACLs again.
	membersDecidedInBatch bool
}

func propfindOf(props string) string {
	return `<D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop>` + props + `</D:prop></D:propfind>`
}

// multigetOf is a calendar-multiget of calendar 12's events for props.
func multigetOf(props string) string {
	return `<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop>` + props +
		`</D:prop><D:href>/dav/calendars/12/a.ics</D:href><D:href>/dav/calendars/12/b.ics</D:href></C:calendar-multiget>`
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
				membersDecidedInBatch: target.path != "/dav/calendars/",
			})
		}
	}
	requests = append(requests,
		aclPrefetchRequest{name: "multiget privileges", method: "REPORT", target: "/dav/calendars/12/",
			body: multigetOf(`<D:getetag/><D:current-user-privilege-set/><D:acl/>`), membersDecidedInBatch: true},
		aclPrefetchRequest{name: "principal search acl", method: "REPORT", target: "/dav/principals/", body: principalSearchRequestBody("anyof", `<d:displayname/><d:acl/><d:current-user-privilege-set/>`,
			principalSearchTerm{searchDisplayName, "e"}, principalSearchTerm{searchEmail, "example"})},
	)
	return requests
}()

// TestDecorationReadsEachACLPathOnce holds a request to one read of each
// ACL path, however many of its answers name or inherit it and whatever
// properties it asks for. Requests whose members memberACLDecider decides
// are left out (membersDecidedInBatch); TestDecorationAnswersMatchGolden
// still holds their answers.
func TestDecorationReadsEachACLPathOnce(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	for _, request := range aclPrefetchRequests {
		if request.membersDecidedInBatch {
			continue
		}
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

// TestDecorationReadsNoCachedCollectionACLAgain holds requests over calendar
// 12's members to the reads of the collection's ACL the same request makes
// without asking for an ACL property: decoration finds it in the cache.
func TestDecorationReadsNoCachedCollectionACLAgain(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	collectionReads := func(t *testing.T, method, depth, body string) int {
		t.Helper()
		h, acls := aclPrefetchServer()
		if rr := serveDirectAs(h, sharee, method, "/dav/calendars/12/", depth, body); rr.Code != http.StatusMultiStatus {
			t.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
		}
		return acls.reads["/dav/calendars/12"]
	}
	for _, request := range aclPrefetchRequests {
		if !request.membersDecidedInBatch {
			continue
		}
		t.Run(request.name, func(t *testing.T) {
			without := propfindOf(`<D:displayname/>`)
			if request.method == "REPORT" {
				without = multigetOf(`<D:getetag/>`)
			}
			if got, want := collectionReads(t, request.method, request.depth, request.body), collectionReads(t, request.method, request.depth, without); got != want {
				t.Errorf("collection ACL reads = %d, want %d as without ACL properties", got, want)
			}
		})
	}
}

const aclPrefetchGoldenPath = "testdata/propfind_acl_prefetch_golden.json"

// TestDecorationAnswersMatchGolden holds every answer of
// TestDecorationReadsEachACLPathOnce to the one recorded while decoration
// read every ACL path of its answers again. CALCARD_UPDATE_GOLDEN=1 records
// the current answers instead.
func TestDecorationAnswersMatchGolden(t *testing.T) {
	sharee := &store.User{ID: aclPrefetchSharee, PrimaryEmail: "sharee@example.com", FullName: "Sharee"}
	got := map[string]string{}
	for _, request := range aclPrefetchRequests {
		h, _ := aclPrefetchServer()
		rr := serveDirectAs(h, sharee, request.method, request.target, request.depth, request.body)
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("%s: status = %d, want 207: %s", request.name, rr.Code, rr.Body.String())
		}
		got[request.name] = rr.Body.String()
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
