package dav

import (
	"context"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 3744 section 3.12 makes DAV:read equivalent to the privileges it
// contains, read-free-busy among them. A deny of read-free-busy ahead of a
// grant of read therefore refuses reading to the methods as well as leaving
// DAV:read out of current-user-privilege-set, and a grant of read ahead of the
// deny still grants everything read contains, as first-match evaluation
// (section 6) decides.
func TestDeniedReadFreeBusyRefusesTheReadThatContainsIt(t *testing.T) {
	const calendarQuery = `<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR"/></C:filter></C:calendar-query>`
	delegate := &store.User{ID: 2}
	tests := []struct {
		name       string
		entries    []store.ACLEntry
		get, query int
	}{
		{
			name:    "read-free-busy denied before read is granted",
			entries: []store.ACLEntry{delegateACE("/dav/calendars/5", "read-free-busy", false), delegateACE("/dav/calendars/5", "read", true)},
			get:     http.StatusNotFound, query: http.StatusForbidden,
		},
		{
			name:    "read granted before read-free-busy is denied",
			entries: []store.ACLEntry{delegateACE("/dav/calendars/5", "read", true), delegateACE("/dav/calendars/5", "read-free-busy", false)},
			get:     http.StatusOK, query: http.StatusMultiStatus,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := objectWriteServer(&fakeLockRepo{}, tc.entries)
			if rr := serveDirectAs(h.ServeHTTP, delegate, http.MethodGet, "/dav/calendars/5/event.ics", "", ""); rr.Code != tc.get {
				t.Errorf("GET = %d, want %d: %s", rr.Code, tc.get, rr.Body.String())
			}
			if rr := serveDirectAs(h.ServeHTTP, delegate, "REPORT", "/dav/calendars/5/", "1", calendarQuery); rr.Code != tc.query {
				t.Errorf("calendar-query = %d, want %d: %s", rr.Code, tc.query, rr.Body.String())
			}
		})
	}
}

// A member's ACL decides each privilege an aggregate contains ahead of its
// collection's, and a part the member leaves undecided is decided by the
// collection, so a member granting one part does not take away the aggregate
// the collection grants.
func TestACLPrivilegeCheckDecidesAggregatesPartByPartThroughMemberAndCollection(t *testing.T) {
	delegate := &store.User{ID: 2}
	tests := []struct {
		name       string
		member     string
		collection string
		privilege  string
		want       bool
	}{
		{"read-free-busy on the member, read on the calendar", "read-free-busy", "read", "read", true},
		{"write-content on the member, write on the calendar", "write-content", "write", "write", true},
		{"write-content on the member alone", "write-content", "read", "write", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := objectWriteServer(&fakeLockRepo{}, []store.ACLEntry{
				delegateACE("/dav/calendars/5/event", tc.member, true),
				delegateACE("/dav/calendars/5", tc.collection, true),
			})
			got, err := h.checkACLPrivilege(context.Background(), delegate, "/dav/calendars/5/event.ics", tc.privilege)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("checkACLPrivilege(%s) = %t, want %t", tc.privilege, got, tc.want)
			}
		})
	}
}
