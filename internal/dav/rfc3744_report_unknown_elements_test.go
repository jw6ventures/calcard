package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 3744 section 10 carries the RFC 4918 section 17 rule that a recipient
// ignores elements it does not know: an element of another namespace in a
// principal report or expand-property body is processed as if it were absent,
// while an element the DAV: namespace does not define still makes the body
// malformed.
func TestACLReportsIgnoreElementsOfOtherNamespaces(t *testing.T) {
	tests := []struct {
		name, target, body string
		status             int
	}{
		{"principal-match", "/dav/principals/", `<D:principal-match xmlns:D="DAV:" xmlns:X="urn:x"><X:hint/><D:self/><X:hint/></D:principal-match>`, http.StatusMultiStatus},
		{"principal-property-search", "/dav/principals/", `<D:principal-property-search xmlns:D="DAV:" xmlns:X="urn:x"><X:hint/><D:property-search><X:hint/><D:prop><D:displayname/></D:prop><X:hint/><D:match>own</D:match></D:property-search><X:hint/></D:principal-property-search>`, http.StatusMultiStatus},
		{"principal-search-property-set", "/dav/principals/", `<D:principal-search-property-set xmlns:D="DAV:" xmlns:X="urn:x"><X:hint/></D:principal-search-property-set>`, http.StatusOK},
		{"expand-property", "/dav/principals/1/", `<D:expand-property xmlns:D="DAV:" xmlns:X="urn:x"><X:hint/><D:property name="principal-URL"><X:hint/><D:property name="displayname"/></D:property></D:expand-property>`, http.StatusMultiStatus},
		{"principal-match with an undefined DAV: element", "/dav/principals/", `<D:principal-match xmlns:D="DAV:"><D:bogus/><D:self/></D:principal-match>`, http.StatusBadRequest},
		{"principal-property-search with an undefined DAV: element", "/dav/principals/", `<D:principal-property-search xmlns:D="DAV:"><D:property-search><D:prop><D:displayname/></D:prop><D:match>own</D:match><D:bogus/></D:property-search></D:principal-property-search>`, http.StatusBadRequest},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalSearchServer().ServeHTTP, &store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"}, "REPORT", tc.target, "", tc.body)
			if rr.Code != tc.status {
				t.Fatalf("REPORT = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
			if tc.status == http.StatusMultiStatus {
				assertStrictMultistatus(t, rr.Body.Bytes(), nil)
				decodeMultistatus(t, rr).assertHrefs(t, "/dav/principals/1/")
			}
		})
	}
}

// RFC 3744 sections 9.2 to 9.5 define the principal reports only for Depth 0,
// the value a missing Depth header means (RFC 3253 section 3.6); any other
// Depth is a 400.
func TestACLReportsAreDefinedOnlyForDepthZero(t *testing.T) {
	bodies := map[string]string{
		"acl-principal-prop-set":    `<D:acl-principal-prop-set xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:acl-principal-prop-set>`,
		"principal-match":           `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`,
		"principal-property-search": `<D:principal-property-search xmlns:D="DAV:"><D:property-search><D:prop><D:displayname/></D:prop><D:match>own</D:match></D:property-search></D:principal-property-search>`,
	}
	for name, body := range bodies {
		for depth, status := range map[string]int{"": http.StatusMultiStatus, "0": http.StatusMultiStatus, "1": http.StatusBadRequest, "infinity": http.StatusBadRequest} {
			rr := serveDirectAs(principalSearchServer().ServeHTTP, &store.User{ID: 1, FullName: "Owner"}, "REPORT", "/dav/calendars/5/", depth, body)
			if rr.Code != status {
				t.Errorf("%s with Depth %q = %d, want %d: %s", name, depth, rr.Code, status, rr.Body.String())
			}
		}
	}
}
