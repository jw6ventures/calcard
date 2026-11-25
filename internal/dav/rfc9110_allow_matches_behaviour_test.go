package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// allowProbeMethods are the methods a resource's Allow header is checked
// against: the DAV methods CalCard serves somewhere and the HTTP methods it
// serves nowhere.
var allowProbeMethods = []string{
	"OPTIONS", "HEAD", "GET", "PROPFIND", "PROPPATCH", "MKCOL", "MKCALENDAR", "PUT", "DELETE",
	"REPORT", "COPY", "MOVE", "LOCK", "UNLOCK", "ACL", "POST", "PATCH",
}

// allowProbeServer is a DAV server holding calendar 1 with one event and
// address book 5 with one contact, both owned by user 1.
func allowProbeServer() *DavServer {
	return NewDavServer(Options{Store: &store.Store{
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: {ID: 1, UserID: 1, Name: "Cal"}}},
		Events: &fakeEventRepo{events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "e"},
		}},
		AddressBooks: &fakeAddressBookRepo{books: map[int64]*store.AddressBook{5: {ID: 5, UserID: 1, Name: "Contacts"}}},
		Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "x"},
		}},
		Locks:      &fakeLockRepo{},
		ACLEntries: &fakeACLRepo{},
	}})
}

// allowProbeRequest is a well-formed request for method on target, so that a
// refusal it draws comes from the resource and not from a malformed request.
func allowProbeRequest(method, target string) *http.Request {
	bodies := map[string]string{
		"PROPFIND":  `<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`,
		"PROPPATCH": `<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:displayname>x</D:displayname></D:prop></D:set></D:propertyupdate>`,
		"REPORT":    `<D:expand-property xmlns:D="DAV:"><D:property name="owner"/></D:expand-property>`,
		"LOCK":      `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`,
		"ACL":       `<D:acl xmlns:D="DAV:"/>`,
	}
	contentType := "application/xml"
	body := bodies[method]
	if method == http.MethodPut && strings.HasSuffix(target, ".vcf") {
		body, contentType = buildVCard("3.0", "UID:alice", "FN:Alice"), "text/vcard"
	} else if method == http.MethodPut {
		body, contentType = buildCalendarObject(buildVEvent("event")), "text/calendar"
	}
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, target, nil)
	} else {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Depth", "0")
	destination := "/dav/calendars/1/copy.ics"
	if strings.Contains(target, "addressbooks") {
		destination = "/dav/addressbooks/5/copy.vcf"
	}
	req.Header.Set("Destination", "https://example.com"+destination)
	req.Header.Set("Lock-Token", "<opaquelocktoken:none>")
	return req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
}

func serveAllowProbe(method, target string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	allowProbeServer().ServeHTTP(rr, allowProbeRequest(method, target))
	return rr
}

// refusalStatus is the answer to a method the resource's Allow omits: 405,
// except that the read-only birthday calendar refuses its writes as forbidden.
func refusalStatus(method, target string) int {
	if strings.HasPrefix(target, "/dav/calendars/-1/") && isBirthdayCalendarMutation(method) {
		return http.StatusForbidden
	}
	return http.StatusMethodNotAllowed
}

func containsToken(tokens []string, want string) bool {
	for _, token := range tokens {
		if token == want {
			return true
		}
	}
	return false
}

// RFC 9110 §15.5.6 and RFC 4918 §10.2: Allow names the methods the resource
// supports, so a method it names is served and one it omits is a 405. Every
// kind of resource is held to both halves, and the method in each request is
// well formed, so a refusal comes from the resource.
func TestAllowHeaderMatchesWhatTheResourceServes(t *testing.T) {
	targets := []string{
		"/dav/", "/dav/principals/", "/dav/principals/1/",
		"/dav/calendars/", "/dav/calendars/1/", "/dav/calendars/1/event.ics",
		"/dav/calendars/-1/", "/dav/calendars/-1/birthday.ics",
		"/dav/addressbooks/", "/dav/addressbooks/5/", "/dav/addressbooks/5/alice.vcf",
	}
	for _, target := range targets {
		t.Run(target, func(t *testing.T) {
			options := httptest.NewRecorder()
			allowProbeServer().ServeHTTP(options, httptest.NewRequest(http.MethodOptions, target, nil))
			advertised := headerTokens(options.Header().Get("Allow"))

			for _, method := range allowProbeMethods {
				rr := serveAllowProbe(method, target)
				if !containsToken(advertised, method) {
					if want := refusalStatus(method, target); rr.Code != want {
						t.Errorf("%s %s = %d, want %d: Allow omits it", method, target, rr.Code, want)
					}
					assertHeaderLacksToken(t, rr, "Allow", method)
					continue
				}
				absent := (method == http.MethodGet || method == http.MethodHead) && rr.Code == http.StatusNotFound && !strings.Contains(target, "birthday.ics")
				if rr.Code == http.StatusMethodNotAllowed || rr.Code == http.StatusNotImplemented ||
					strings.Contains(rr.Body.String(), "unsupported") || absent {
					t.Errorf("%s %s = %d %q, but Allow %v advertises it", method, target, rr.Code, rr.Body.String(), advertised)
				}
			}
		})
	}
}

// A 405 names the methods the resource serves.
func TestRefusedMethodAnswersWithTheResourcesAllow(t *testing.T) {
	options := httptest.NewRecorder()
	allowProbeServer().ServeHTTP(options, httptest.NewRequest(http.MethodOptions, "/dav/calendars/1/", nil))

	refused := serveAllowProbe(http.MethodPost, "/dav/calendars/1/")

	if refused.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST = %d, want 405", refused.Code)
	}
	if got, want := refused.Header().Get("Allow"), options.Header().Get("Allow"); got != want {
		t.Fatalf("405 Allow = %q, OPTIONS Allow = %q", got, want)
	}
}

// Every method a captured client sends is one the resource it targets
// advertises.
func TestClientTrafficMethodsAreAdvertised(t *testing.T) {
	credentials := encodeBasicCredentials("capture-user", "capture-password")
	for _, file := range clientTrafficFiles {
		for i, captured := range loadClientTraffic(t, file) {
			req := captured.httpRequest(t, credentials)
			options := httptest.NewRecorder()
			allowProbeServer().ServeHTTP(options, httptest.NewRequest(http.MethodOptions, req.URL.Path, nil))
			if !containsToken(headerTokens(options.Header().Get("Allow")), captured.Method) {
				t.Errorf("%s request %d: %s %s is not in Allow %q", file, i+1, captured.Method, req.URL.Path, options.Header().Get("Allow"))
			}
		}
	}
}
