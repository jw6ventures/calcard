package dav

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func newCalendarPutRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodPut, path, body)
	req.Header.Set("Content-Type", "text/calendar")
	return req
}

func newAddressBookPutRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodPut, path, body)
	req.Header.Set("Content-Type", "text/vcard")
	return req
}

// putResource PUTs body to target as user, typed text/vcard under the address
// books and text/calendar elsewhere, with header set on top.
func putResource(h http.Handler, user *store.User, target, body string, header map[string]string) *httptest.ResponseRecorder {
	contentType := "text/calendar"
	if strings.HasPrefix(target, "/dav/addressbooks/") {
		contentType = "text/vcard"
	}
	req := httptest.NewRequest(http.MethodPut, target, strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	for name, value := range header {
		req.Header.Set(name, value)
	}
	return serve(h, user, req)
}

// mustPutCreated PUTs body to a new resource as user, stops the test unless
// the server created it, and returns the ETag the server answered with.
func mustPutCreated(t *testing.T, h http.Handler, user *store.User, target, body string, header map[string]string) string {
	t.Helper()
	rr := putResource(h, user, target, body, header)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT %s = %d, want 201; body: %s", target, rr.Code, rr.Body.String())
	}
	return rr.Header().Get("ETag")
}

func putCalendarObject(t *testing.T, h *DavServer, name, body string) *httptest.ResponseRecorder {
	t.Helper()
	return putResource(h, &store.User{ID: 1}, "/dav/calendars/1/"+name, body, nil)
}

// mustPutCalendarObject PUTs body to calendar 1 as name and stops the test
// unless the server created it.
func mustPutCalendarObject(t *testing.T, h *DavServer, name, body string) *httptest.ResponseRecorder {
	t.Helper()
	rr := putCalendarObject(t, h, name, body)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT %s = %d, want 201; body: %s", name, rr.Code, rr.Body.String())
	}
	return rr
}

func serveAs(t *testing.T, h *DavServer, method, target, body string, depth string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	var req *http.Request
	if reader != nil {
		req = httptest.NewRequest(method, target, reader)
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	if depth != "" {
		req.Header.Set("Depth", depth)
	}
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1, PrimaryEmail: "owner@example.com"}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func serveAsUser(t *testing.T, h *DavServer, user *store.User, method, target, body, depth string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if depth != "" {
		req.Header.Set("Depth", depth)
	}
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func davResponseForHref(t *testing.T, body, href string) string {
	t.Helper()
	hrefIndex := strings.Index(body, ">"+href+"</d:href>")
	if hrefIndex < 0 {
		t.Fatalf("response for href %q not found in %s", href, body)
	}
	start := strings.LastIndex(body[:hrefIndex], "<d:response>")
	endOffset := strings.Index(body[hrefIndex:], "</d:response>")
	if start < 0 || endOffset < 0 {
		t.Fatalf("malformed response for href %q in %s", href, body)
	}
	return body[start : hrefIndex+endOffset+len("</d:response>")]
}

type errReader struct{}

func (errReader) Read(p []byte) (int, error) { return 0, errors.New("boom") }

func ptrTime(t time.Time) *time.Time {
	return &t
}

// newCopyMoveRequest builds a COPY or MOVE of source onto destination, sent by
// user. The destination is given as a path and sent as an absolute URL.
func newCopyMoveRequest(method, source, destination string, user *store.User) *http.Request {
	req := httptest.NewRequest(method, source, nil)
	req.Header.Set("Destination", "https://example.com"+destination)
	return req.WithContext(auth.WithUser(req.Context(), user))
}

// exclusiveWriteLock is a depth-0 exclusive write lock held by userID that
// stays active for an hour.
func exclusiveWriteLock(token, resourcePath string, userID int64) *store.Lock {
	return &store.Lock{
		Token:        token,
		ResourcePath: resourcePath,
		UserID:       userID,
		LockScope:    "exclusive",
		LockType:     "write",
		Depth:        "0",
		ExpiresAt:    time.Now().Add(time.Hour),
	}
}

// assertBodyMentions fails, without stopping the test, for every string of
// present the body lacks and every string of absent it carries.
func assertBodyMentions(t *testing.T, why, body string, present, absent []string) {
	t.Helper()
	for _, want := range present {
		if !strings.Contains(body, want) {
			t.Errorf("%s: missing %q in %s", why, want, body)
		}
	}
	for _, unwanted := range absent {
		if strings.Contains(body, unwanted) {
			t.Errorf("%s: unexpected %q in %s", why, unwanted, body)
		}
	}
}

// assertResponseProperties stops the test at the first fragment of want the
// multistatus response element lacks, or the first fragment of unwanted it
// carries. assertBodyMentions reports every miss and lets the test go on.
func assertResponseProperties(t *testing.T, response string, want, unwanted []string) {
	t.Helper()
	for _, fragment := range want {
		if !strings.Contains(response, fragment) {
			t.Fatalf("expected requested property content %q in %s", fragment, response)
		}
	}
	for _, fragment := range unwanted {
		if strings.Contains(response, fragment) {
			t.Fatalf("unrequested property %q leaked into %s", fragment, response)
		}
	}
}

// newDAVRequest builds a request carrying header. A nil body sends none.
func newDAVRequest(method, target string, body io.Reader, header map[string]string) *http.Request {
	req := httptest.NewRequest(method, target, body)
	for name, value := range header {
		req.Header.Set(name, value)
	}
	return req
}

// serve sends req to h as user (nil sends it unauthenticated) and returns the recorder.
func serve(h http.Handler, user *store.User, req *http.Request) *httptest.ResponseRecorder {
	if user != nil {
		req = req.WithContext(auth.WithUser(req.Context(), user))
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// serveDirectAs is serve for a request named by method and target. An
// empty depth sets no Depth header and an empty body sends no body.
func serveDirectAs(handle http.Handler, user *store.User, method, target, depth, body string) *httptest.ResponseRecorder {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	var header map[string]string
	if depth != "" {
		header = map[string]string{"Depth": depth}
	}
	return serve(handle, user, newDAVRequest(method, target, reader, header))
}

// directResponseExpect lists what a handler response must satisfy. Zero
// fields are not checked. why names the requirement and prefixes every failure.
type directResponseExpect struct {
	why       string
	status    int
	notStatus int
	headers   map[string]string
	contains  []string
	omits     []string
}

func assertDirectResponse(t *testing.T, rr *httptest.ResponseRecorder, want directResponseExpect) {
	t.Helper()
	if want.status != 0 && rr.Code != want.status {
		t.Fatalf("%s: expected status %d, got %d: %s", want.why, want.status, rr.Code, rr.Body.String())
	}
	if want.notStatus != 0 && rr.Code == want.notStatus {
		t.Errorf("%s: status must not be %d, got %d: %s", want.why, want.notStatus, rr.Code, rr.Body.String())
	}
	for name, value := range want.headers {
		if got := rr.Header().Get(name); got != value {
			t.Errorf("%s: header %s = %q, want %q", want.why, name, got, value)
		}
	}
	assertBodyMentions(t, want.why, rr.Body.String(), want.contains, want.omits)
}

// copyMoveCalendarRepo is user 1's editable "Work" (2) and "Archive" (3)
// calendars.
func copyMoveCalendarRepo() *fakeCalendarRepo {
	return &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
			{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Archive"}, Editor: true},
		},
	}
}

// twoAddressBooks is user 1's address books 5 and 6, named source and
// destination.
func twoAddressBooks(source, destination string, updatedAt time.Time) *fakeAddressBookRepo {
	return &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: source, UpdatedAt: updatedAt},
		6: {ID: 6, UserID: 1, Name: destination, UpdatedAt: updatedAt},
	}}
}

// delegateACE is an ACL entry on resourcePath for the delegate principal (2).
func delegateACE(resourcePath, privilege string, grant bool) store.ACLEntry {
	return store.ACLEntry{ResourcePath: resourcePath, PrincipalHref: "/dav/principals/2/", IsGrant: grant, Privilege: privilege}
}

func skipUnderRace(t testing.TB, why string) {
	t.Helper()
	if raceDetectorEnabled {
		t.Skip(why)
	}
}

func skipShort(t testing.TB, why string) {
	t.Helper()
	if testing.Short() {
		t.Skip(why)
	}
}
