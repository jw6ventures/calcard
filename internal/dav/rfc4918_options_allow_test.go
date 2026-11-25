package dav

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func optionsFor(t *testing.T, target string) *httptest.ResponseRecorder {
	t.Helper()
	h := NewDavServer(Options{})
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodOptions, target, nil))
	if rr.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS %s = %d, want 204", target, rr.Code)
	}
	return rr
}

// RFC 4918 §10.2: Allow on an OPTIONS response lists the methods the target
// resource supports, so a client can tell an address book from an address
// object, and a principal from either. A path that may name a resource still to
// be created keeps the creation method for its kind.
func TestRFC4918_OptionsAllowFollowsTheResourceKind(t *testing.T) {
	tests := []struct {
		target  string
		present []string
		absent  []string
	}{
		{target: "/dav/", present: []string{"OPTIONS", "PROPFIND", "REPORT"}, absent: []string{"GET", "HEAD", "PROPPATCH", "PUT", "DELETE", "MKCOL", "MKCALENDAR", "COPY", "MOVE"}},
		{target: "/dav/principals/", present: []string{"PROPFIND", "REPORT"}, absent: []string{"GET", "HEAD", "PROPPATCH", "PUT", "DELETE", "MKCOL", "MKCALENDAR", "COPY", "MOVE"}},
		{target: "/dav/principals/1/", present: []string{"PROPFIND", "REPORT"}, absent: []string{"GET", "HEAD", "PROPPATCH", "PUT", "DELETE", "MKCOL", "MKCALENDAR", "COPY", "MOVE"}},
		{target: "/dav/calendars/", present: []string{"PROPFIND", "REPORT", "MKCALENDAR"}, absent: []string{"GET", "HEAD", "PROPPATCH", "PUT", "DELETE", "MKCOL", "COPY", "MOVE"}},
		{target: "/dav/calendars/1/", present: []string{"PROPFIND", "PROPPATCH", "REPORT", "MKCALENDAR", "DELETE", "COPY", "MOVE"}, absent: []string{"GET", "HEAD", "MKCOL", "PUT"}},
		{target: "/dav/calendars/1/event.ics", present: []string{"GET", "HEAD", "PUT", "DELETE", "COPY", "MOVE", "LOCK", "UNLOCK", "MKCALENDAR"}, absent: []string{"MKCOL"}},
		{target: "/dav/calendars/-1/", present: []string{"PROPFIND", "REPORT"}, absent: []string{"GET", "HEAD", "PUT", "DELETE", "MKCOL", "MKCALENDAR", "COPY", "MOVE", "LOCK", "UNLOCK", "ACL"}},
		{target: "/dav/addressbooks/", present: []string{"PROPFIND", "REPORT"}, absent: []string{"GET", "HEAD", "PROPPATCH", "PUT", "DELETE", "MKCOL", "MKCALENDAR", "COPY", "MOVE"}},
		{target: "/dav/addressbooks/5/", present: []string{"PROPFIND", "PROPPATCH", "REPORT", "MKCOL", "LOCK"}, absent: []string{"GET", "HEAD", "PUT", "DELETE", "COPY", "MOVE"}},
		{target: "/dav/addressbooks/5/alice.vcf", present: []string{"GET", "HEAD", "PUT", "DELETE", "COPY", "MOVE", "LOCK", "UNLOCK"}, absent: []string{"MKCOL", "MKCALENDAR"}},
	}
	for _, tc := range tests {
		t.Run(tc.target, func(t *testing.T) {
			rr := optionsFor(t, tc.target)
			for _, method := range tc.present {
				assertHeaderToken(t, rr, "Allow", method, tc.target+" supports it")
			}
			for _, method := range tc.absent {
				assertHeaderLacksToken(t, rr, "Allow", method)
			}
		})
	}
}

// RFC 4791 §5.1 and RFC 6352 §6.1: every resource that supports the calendaring
// or contact properties, reports or methods carries the compliance class in its
// DAV header; the discovery entry points do too, since a client probes them
// first.
func TestRFC4791_RFC6352_OptionsAdvertiseTheComplianceClasses(t *testing.T) {
	for _, target := range []string{
		"/dav/", "/dav/principals/", "/dav/principals/1/",
		"/dav/calendars/", "/dav/calendars/1/", "/dav/calendars/1/event.ics",
		"/dav/addressbooks/", "/dav/addressbooks/5/", "/dav/addressbooks/5/alice.vcf",
	} {
		t.Run(target, func(t *testing.T) {
			rr := optionsFor(t, target)
			assertHeaderToken(t, rr, "DAV", "calendar-access", "RFC 4791 §5.1")
			assertHeaderToken(t, rr, "DAV", "addressbook", "RFC 6352 §6.1")
			assertHeaderToken(t, rr, "DAV", "access-control", "RFC 3744 §7.2")
		})
	}
}

// RFC 9110 §9.3.7: OPTIONS asks about the target's capabilities; CalCard
// answers it for a resource that does not exist as it would for a present one,
// without credentials, so a client can probe a URL before creating it.
func TestOptionsOnAMissingResourceNeedsNoCredentials(t *testing.T) {
	rr := optionsFor(t, "/dav/calendars/999/missing.ics")
	if rr.Header().Get("DAV") == "" || rr.Header().Get("Allow") == "" {
		t.Fatalf("OPTIONS on a missing resource omitted discovery headers: DAV=%q Allow=%q", rr.Header().Get("DAV"), rr.Header().Get("Allow"))
	}
}
