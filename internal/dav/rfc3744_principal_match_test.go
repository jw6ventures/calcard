package dav

import (
	"net/http"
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
