package dav

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// principalMatchServer serves user 1's calendar 5 with three events: "mine",
// whose urn:x delegate dead property names user 1's principal, "theirs",
// whose names user 2's, and "plain", which carries none.
func principalMatchServer() *DavServer {
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Work"}
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	for _, name := range []string{"mine", "theirs", "plain"} {
		events.events["5:"+name] = &store.Event{CalendarID: 5, UID: name, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(name)), ETag: name}
	}
	delegate := func(resource, principal string) map[string]store.DeadProperty {
		return map[string]store.DeadProperty{"urn:x\x00delegate": {
			ResourcePath: resource, NamespaceURI: "urn:x", LocalName: "delegate",
			InnerXML: `<D:href xmlns:D="DAV:">` + principal + `</D:href>`,
		}}
	}
	return NewDavServer(Options{Store: &store.Store{
		Users:     &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Owner"}}},
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:    events,
		DeadProperties: &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
			"/dav/calendars/5/mine":   delegate("/dav/calendars/5/mine", "/dav/principals/1/"),
			"/dav/calendars/5/theirs": delegate("/dav/calendars/5/theirs", "/dav/principals/2/"),
		}},
		ACLEntries: &fakeACLRepo{},
	}})
}

// RFC 3744 section 9.3: the self form matches the requester's own principal
// among the members of the Request-URI, and the principal-property form
// matches every member whose named property, live or dead, holds an href to
// the requester's principal.
func TestPrincipalMatchMatchesTheRequesterAmongTheMembers(t *testing.T) {
	const self = `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`
	principalProperty := func(property string) string {
		return `<D:principal-match xmlns:D="DAV:" xmlns:X="urn:x"><D:principal-property>` + property + `</D:principal-property></D:principal-match>`
	}
	tests := []struct {
		name, target, body string
		want               []string
	}{
		{"self among the principals", "/dav/principals/", self, []string{"/dav/principals/1/"}},
		{"self in a calendar", "/dav/calendars/5/", self, nil},
		{"principal-URL among the principals", "/dav/principals/", principalProperty("<D:principal-URL/>"), []string{"/dav/principals/1/"}},
		{"a dead property naming the requester", "/dav/calendars/5/", principalProperty("<X:delegate/>"), []string{"/dav/calendars/5/mine.ics"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalMatchServer().ServeHTTP, &store.User{ID: 1, FullName: "Owner"}, "REPORT", tc.target, "0", tc.body)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			assertStrictMultistatus(t, rr.Body.Bytes(), nil)
			decodeMultistatus(t, rr).assertHrefs(t, tc.want...)
		})
	}
}

// RFC 3744 section 9.3 takes either DAV:self or one DAV:principal-property,
// and RFC 3253 section 3.6 refuses a report on a resource that does not
// support it with DAV:supported-report: principal-match is a collection
// report.
func TestPrincipalMatchRefusesMalformedRequests(t *testing.T) {
	tests := []struct {
		name, target, body string
		status             int
	}{
		{"self and principal-property", "/dav/calendars/5/", `<D:principal-match xmlns:D="DAV:"><D:self/><D:principal-property><D:owner/></D:principal-property></D:principal-match>`, http.StatusBadRequest},
		{"two properties", "/dav/calendars/5/", `<D:principal-match xmlns:D="DAV:"><D:principal-property><D:owner/><D:principal-URL/></D:principal-property></D:principal-match>`, http.StatusBadRequest},
		{"a calendar object", "/dav/calendars/5/mine.ics", `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`, http.StatusForbidden},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalMatchServer().ServeHTTP, &store.User{ID: 1, FullName: "Owner"}, "REPORT", tc.target, "0", tc.body)
			if tc.status == http.StatusForbidden {
				assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
				return
			}
			if rr.Code != tc.status {
				t.Fatalf("REPORT = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
		})
	}
}

// delegateMembersServer is largeEventsServer with a urn:x delegate dead
// property on every member, naming user 1's principal on the odd ones and
// user 2's on the even ones, and a 4 KiB urn:x other no match compares.
func delegateMembersServer(count, size int) (*DavServer, *store.User, *fakeEventRepo, *fakeDeadPropertyRepo) {
	h, user, events := largeEventsServer(count, size)
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{}}
	for i := 1; i <= count; i++ {
		path := fmt.Sprintf("/dav/calendars/1/event-%03d", i)
		principal := "/dav/principals/2/"
		if i%2 == 1 {
			principal = "/dav/principals/1/"
		}
		dead.properties[path] = map[string]store.DeadProperty{
			"urn:x\x00delegate": {ResourcePath: path, NamespaceURI: "urn:x", LocalName: "delegate", InnerXML: `<D:href xmlns:D="DAV:">` + principal + `</D:href>`},
			"urn:x\x00other":    {ResourcePath: path, NamespaceURI: "urn:x", LocalName: "other", InnerXML: strings.Repeat("o", 4096)},
		}
	}
	h.store.DeadProperties = dead
	return h, user, events, dead
}

const delegateMatchBody = `<D:principal-match xmlns:D="DAV:" xmlns:X="urn:x"><D:principal-property><X:delegate/></D:principal-property><D:prop><D:getetag/></D:prop></D:principal-match>`

// principal-match (RFC 3744 §9.3) walks every member of the Request-URI at
// any depth but answers only the matches. It reads what matching compares --
// here the delegate property, and no member body or other dead property --
// builds only the matches, with only the properties requested, and charges
// them to the multistatus byte budget as it goes: past the ceiling it stops
// with 507 rather than walking the rest of the collection first.
func TestPrincipalMatchReadsOnlyWhatMatchingAndTheAnswerNeed(t *testing.T) {
	h, user, events, dead := delegateMembersServer(40, 16<<10)
	ms := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "0", delegateMatchBody))
	var want []string
	for i := 1; i <= 40; i += 2 {
		want = append(want, fmt.Sprintf("/dav/calendars/1/event-%03d.ics", i))
	}
	ms.assertHrefs(t, want...)
	match := ms.responseForHref(t, want[0])
	match.assertPropStatus(t, davQN("getetag"), http.StatusOK)
	if names := match.propNames(); len(names) != 1 {
		t.Errorf("match carries %v, want the requested getetag alone", names)
	}
	if len(events.bodyBatchBytes) != 0 || events.bodyPageLookupCount != 0 {
		t.Fatalf("member bodies read: %d body batches, %d pages with bodies; want metadata alone", len(events.bodyBatchBytes), events.bodyPageLookupCount)
	}
	delegate := []store.QName{{NamespaceURI: "urn:x", LocalName: "delegate"}}
	for i, names := range dead.selectedNames {
		if !slices.Equal(names, delegate) {
			t.Fatalf("dead property read %d selected %v, want only %v", i, names, delegate)
		}
	}
	if valueBytes := len(`<D:href xmlns:D="DAV:">/dav/principals/1/</D:href>`); dead.returnedBytes != 40*valueBytes {
		t.Fatalf("dead property values read = %d octets, want the 40 delegates alone (%d)", dead.returnedBytes, 40*valueBytes)
	}

	// Matches past the ceiling stop the walk at the first page of members.
	h, user, events, _ = delegateMembersServer(3*multistatusPageSize, 0)
	h.cfg = byteBudgetConfig(8 << 10)
	if rr := serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "0", delegateMatchBody); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 past the ceiling: %.300s", rr.Code, rr.Body.String())
	}
	if events.metadataLookupCount != 1 {
		t.Fatalf("member pages walked = %d, want the first alone", events.metadataLookupCount)
	}
}

// sharedDeniedMembersServer serves calendar 5, owned by user 9 and shared
// with user 1 for reading, holding count members of which user 1 is denied
// read on every one but the first (RFC 3744 §5.5 member ACEs).
func sharedDeniedMembersServer(count int) (*DavServer, *store.User, *fakeEventRepo) {
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	acl := &fakeACLRepo{}
	for i := 1; i <= count; i++ {
		name := fmt.Sprintf("event-%03d", i)
		events.events["5:"+name] = &store.Event{ID: int64(i), CalendarID: 5, UID: name, ResourceName: name, ETag: name, RawICAL: buildCalendarObject(buildVEvent(name))}
		if i > 1 {
			acl.entries = append(acl.entries, store.ACLEntry{ResourcePath: "/dav/calendars/5/" + name, PrincipalHref: "/dav/principals/1/", IsGrant: false, Privilege: "read"})
		}
	}
	shared := store.CalendarAccess{Calendar: store.Calendar{ID: 5, UserID: 9, Name: "Shared"}, Shared: true, Privileges: store.CalendarPrivileges{Read: true}, PrivilegesResolved: true}
	h := NewDavServer(Options{Store: &store.Store{
		Users:      &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Reader"}}},
		Calendars:  &fakeCalendarRepo{accessible: []store.CalendarAccess{shared}},
		Events:     events,
		ACLEntries: acl,
	}})
	return h, &store.User{ID: 1, PrimaryEmail: "reader@example.com"}, events
}

// The candidate row limit bounds the rows principal-match reads, not the
// members it may read of them: a member the requester is denied costs the
// walk its row as one it may read does. A shared calendar whose members are
// nearly all denied is refused with 507 once the rows read pass the limit,
// though few responses survive authorization, and is answered under a limit
// its rows fit.
func TestPrincipalMatchCountsDeniedMembersAgainstTheCandidateRowLimit(t *testing.T) {
	const members, limit = 600, 300
	const selfBody = `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`
	h, user, events := sharedDeniedMembersServer(members)
	cfg := byteBudgetConfig(defaultMaxMultistatusBytes)
	cfg.DAV.MaxReportCandidateRows = limit
	h.cfg = cfg
	if rr := serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/5/", "0", selfBody); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 for %d member rows past a %d-row limit: %.300s", rr.Code, members, limit, rr.Body.String())
	}
	if pages := events.metadataLookupCount; pages > (limit+multistatusPageSize-1)/multistatusPageSize+1 {
		t.Fatalf("member pages read = %d, past the limit and one page", pages)
	}

	h, user, _ = sharedDeniedMembersServer(members)
	cfg = byteBudgetConfig(defaultMaxMultistatusBytes)
	cfg.DAV.MaxReportCandidateRows = members
	h.cfg = cfg
	decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/5/", "0", selfBody)).assertHrefs(t)
}

// RFC 3744 §9.3 matches the members of the Request-URI, not the Request-URI
// itself, so a property the collection stores is never read: an empty
// calendar whose own delegate property is past the multistatus ceiling is
// answered with an empty multistatus.
func TestPrincipalMatchReadsNothingOfTheRequestURI(t *testing.T) {
	const maxBytes = 256 << 10
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Empty"}
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/5": {"urn:x\x00delegate": {ResourcePath: "/dav/calendars/5", NamespaceURI: "urn:x", LocalName: "delegate",
			InnerXML: `<D:href xmlns:D="DAV:">/dav/principals/1/</D:href>` + strings.Repeat(" ", maxBytes)}},
	}}
	h := NewDavServer(Options{Store: &store.Store{
		Users:          &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Owner"}}},
		Calendars:      &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:         &fakeEventRepo{events: map[string]*store.Event{}},
		DeadProperties: dead,
		ACLEntries:     &fakeACLRepo{},
	}})
	h.cfg = byteBudgetConfig(maxBytes)
	decodeMultistatus(t, serveDirectAs(h.ServeHTTP, &store.User{ID: 1}, "REPORT", "/dav/calendars/5/", "0", delegateMatchBody)).assertHrefs(t)
	if dead.returnedBytes != 0 {
		t.Fatalf("read %d octets of the Request-URI's own dead properties", dead.returnedBytes)
	}
}
