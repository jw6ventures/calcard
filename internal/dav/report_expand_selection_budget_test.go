package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// expandedUIDSelection is a CALDAV:calendar-data asking for each instance of
// January 2024 expanded, and only the UID of each (RFC 4791 §9.6.1, §9.6.5).
const expandedUIDSelection = `<C:calendar-data>
    <C:comp name="VCALENDAR"><C:comp name="VEVENT"><C:prop name="UID"/></C:comp></C:comp>
    <C:expand start="20240101T000000Z" end="20240201T000000Z"/>
  </C:calendar-data>`

// An expansion is charged against the projection's byte limit for what the
// client is sent of each instance: the CALDAV:comp/prop selection narrows
// every instance as it is built, keeping its synthesized RECURRENCE-ID,
// before it is charged. Sixteen instances each repeating a 1 KiB
// DESCRIPTION pass an 8 KiB limit, but their UIDs do not, so a client
// selecting only UID gets its data rather than a 507 -- in a query, a
// multiget and a sync alike.
func TestExpandedInstancesAreChargedAsTheSelectionNarrowsThem(t *testing.T) {
	owner := &store.User{ID: 1}
	for _, tc := range []struct{ name, depth, body string }{
		{name: "calendar-query", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/>` + expandedUIDSelection + `</D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`},
		{name: "calendar-multiget", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/>` + expandedUIDSelection + `</D:prop>
  <D:href>/dav/calendars/1/event-00001.ics</D:href>
</C:calendar-multiget>`},
		{name: "sync-collection", body: initialSyncBody(`<D:getetag/>`+expandedUIDSelection, "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := largeEventServer(t, byteBudgetConfig(8*1024), 1, 1024, "RRULE:FREQ=DAILY;COUNT=16")

			rr := serveDirectAs(h.ServeHTTP, owner, "REPORT", "/dav/calendars/1/", tc.depth, tc.body)

			body := rr.Body.String()
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("status = %d, want 207: %s", rr.Code, body)
			}
			if strings.Contains(body, "507") || strings.Contains(body, "xxxx") {
				t.Fatalf("the answer refused the data or carried the declined DESCRIPTION:\n%s", body)
			}
			if got := strings.Count(body, "RECURRENCE-ID"); got != 16 {
				t.Fatalf("the answer carries %d instances, want all 16 with their RECURRENCE-ID:\n%s", got, body)
			}
		})
	}
}
