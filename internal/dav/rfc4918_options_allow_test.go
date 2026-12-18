package dav

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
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
		{target: "/dav/addressbooks/5/", present: []string{"PROPFIND", "PROPPATCH", "REPORT", "LOCK"}, absent: []string{"GET", "HEAD", "PUT", "DELETE", "COPY", "MOVE"}},
		{target: "/dav/addressbooks/NewBook/", present: []string{"MKCOL"}},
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

// Whether an address book path names a book, which decides whether its Allow
// lists MKCOL, only the store can tell. A store that cannot answer leaves the
// path's own methods in Allow rather than fail an OPTIONS, or a 405 the
// method table decides, with a server error.
func TestAllowListsThePathsMethodsWhenTheStoreCannotTellABookIsThere(t *testing.T) {
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: &fakeAddressBookRepo{readErr: errors.New("address book store unavailable")}}})
	user := &store.User{ID: 1}
	for _, target := range []string{"/dav/addressbooks/5/", "/dav/addressbooks/Family/"} {
		for _, tc := range []struct {
			method string
			want   int
		}{
			{http.MethodOptions, http.StatusNoContent},
			{http.MethodPut, http.StatusMethodNotAllowed},
			{http.MethodDelete, http.StatusMethodNotAllowed},
		} {
			rr := requestAsUser(h, user, tc.method, target, "", nil)
			if rr.Code != tc.want {
				t.Fatalf("%s %s = %d, want %d: %s", tc.method, target, rr.Code, tc.want, rr.Body.String())
			}
			assertHeaderToken(t, rr, "Allow", "MKCOL", target+" lists its path's methods")
		}
	}
}
