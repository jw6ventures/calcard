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

// copyMoveHandler is the handler for method: Copy for COPY, Move otherwise.
func copyMoveHandler(h *DavServer, method string) http.HandlerFunc {
	if method == "COPY" {
		return h.Copy
	}
	return h.Move
}

// serveCopyMove runs req, which already carries its user, through the COPY or
// MOVE handler its method names.
func serveCopyMove(h *DavServer, req *http.Request) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	copyMoveHandler(h, req.Method)(rr, req)
	return rr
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

// serveDirect calls handle, a DavServer method handler, with req sent as user
// (nil for an unauthenticated request). It bypasses the router and its
// middleware; serveAs and serveAsUser go through DavServer.ServeHTTP instead.
func serveDirect(handle http.HandlerFunc, user *store.User, req *http.Request) *httptest.ResponseRecorder {
	if user != nil {
		req = req.WithContext(auth.WithUser(req.Context(), user))
	}
	rr := httptest.NewRecorder()
	handle(rr, req)
	return rr
}

// serveDirectAs is serveDirect for a request named by method and target. An
// empty depth sets no Depth header and an empty body sends no body.
func serveDirectAs(handle http.HandlerFunc, user *store.User, method, target, depth, body string) *httptest.ResponseRecorder {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	var header map[string]string
	if depth != "" {
		header = map[string]string{"Depth": depth}
	}
	return serveDirect(handle, user, newDAVRequest(method, target, reader, header))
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
