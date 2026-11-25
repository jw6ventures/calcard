package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

const expandOwnerDisplayName = `<D:expand-property xmlns:D="DAV:"><D:property name="owner"><D:property name="displayname"/></D:property></D:expand-property>`

// RFC 3253 section 3.6 applies a REPORT carrying a Depth header to the
// collection and to each member the Depth reaches, answering 207, and a
// missing Depth means Depth 0. RFC 4918 section 10.2 allows only 0, 1 and
// infinity.
func TestExpandPropertyHonoursTheDepthHeader(t *testing.T) {
	owner := &store.User{ID: 1, FullName: "Owner"}
	tests := []struct {
		name, target, depth string
		status              int
		want                []string
	}{
		{"no Depth on a calendar", "/dav/calendars/5/", "", http.StatusMultiStatus, []string{"/dav/calendars/5/"}},
		{"Depth 0 on a calendar", "/dav/calendars/5/", "0", http.StatusMultiStatus, []string{"/dav/calendars/5/"}},
		{"Depth 1 on a calendar", "/dav/calendars/5/", "1", http.StatusMultiStatus, []string{"/dav/calendars/5/", "/dav/calendars/5/event.ics"}},
		{"Depth infinity on an address book", "/dav/addressbooks/6/", "infinity", http.StatusMultiStatus, []string{"/dav/addressbooks/6/", "/dav/addressbooks/6/event.vcf"}},
		{"Depth 2", "/dav/calendars/5/", "2", http.StatusBadRequest, nil},
		{"Depth foo", "/dav/calendars/5/", "foo", http.StatusBadRequest, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(objectWriteServer(&fakeLockRepo{}, nil).ServeHTTP, owner, "REPORT", tc.target, tc.depth, expandOwnerDisplayName)
			if rr.Code != tc.status {
				t.Fatalf("REPORT = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
			if tc.status != http.StatusMultiStatus {
				return
			}
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, tc.want...)
			for _, href := range tc.want {
				owned := ms.responseForHref(t, href).assertPropStatus(t, davQN("owner"), http.StatusOK)
				expanded := assertSoleChild(t, owned, davQN("response"))
				responseFromElement(t, expanded).assertPropValue(t, davQN("displayname"), http.StatusOK, "Owner")
			}
		})
	}
}
