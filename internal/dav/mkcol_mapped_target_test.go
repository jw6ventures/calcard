package dav

import (
	"context"
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func mkcolDisplayNameBody(name string) string {
	return `<?xml version="1.0" encoding="utf-8"?><D:mkcol xmlns:D="DAV:"><D:set><D:prop><D:displayname>` + name + `</D:displayname></D:prop></D:set></D:mkcol>`
}

// racingAddressBookRepo runs race once, inside the first ListByUser call and
// after the books were read: a write another request makes once this one has
// read the state it acts on.
type racingAddressBookRepo struct {
	store.AddressBookRepository
	race  func()
	raced atomic.Bool
}

func (r *racingAddressBookRepo) ListByUser(ctx context.Context, userID int64) ([]store.AddressBook, error) {
	books, err := r.AddressBookRepository.ListByUser(ctx, userID)
	if r.race != nil && r.raced.CompareAndSwap(false, true) {
		r.race()
	}
	return books, err
}

// assertMappedMkcolRefused checks that rr refuses a MKCOL of target, which
// names an address book, with RFC 4918 §9.3.1's 405 and the Allow header
// RFC 9110 §15.5.6 requires on it: the one OPTIONS answers, without MKCOL.
func assertMappedMkcolRefused(t *testing.T, h *DavServer, user *store.User, target string, rr *httptest.ResponseRecorder) {
	t.Helper()
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("MKCOL %s = %d, want 405: %s", target, rr.Code, rr.Body.String())
	}
	options := requestAsUser(h, user, http.MethodOptions, target, "", nil)
	allow := rr.Header().Get("Allow")
	if allow == "" || allow != options.Header().Get("Allow") {
		t.Fatalf("405 Allow = %q, OPTIONS Allow = %q", allow, options.Header().Get("Allow"))
	}
	if slices.Contains(headerTokens(allow), "MKCOL") {
		t.Fatalf("Allow %q advertises MKCOL on an address book", allow)
	}
}

// A MKCOL whose Request-URI already names an address book is refused 405
// (RFC 4918 §9.3.1).
func TestMkcolOnAMappedRequestURIIsMethodNotAllowed(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{5: {ID: 5, UserID: 1, Name: "Contacts"}}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})

	assertMappedMkcolRefused(t, h, user, "/dav/addressbooks/Contacts/", requestAsUser(h, user, "MKCOL", "/dav/addressbooks/Contacts/", "", nil))
	if len(books.books) != 1 {
		t.Fatalf("books = %v, want only the existing one", books.books)
	}
}

// That a MKCOL cannot be applied to a mapped URL is decided before its
// conditional header fields are evaluated (RFC 9110 §13.2.1): the 405 and its
// Allow answer whatever validators the request carries. A numeric segment
// naming a book the requester cannot see still answers as a missing book.
func TestMkcolOnAMappedRequestURIIsMethodNotAllowedWhateverItsConditionalHeaders(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: "Contacts"},
		9: {ID: 9, UserID: 2, Name: "Private"},
	}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})
	for _, header := range []map[string]string{nil, {"If-None-Match": "*"}, {"If-Match": `"bad"`}} {
		for _, target := range []string{"/dav/addressbooks/Contacts/", "/dav/addressbooks/5/"} {
			assertMappedMkcolRefused(t, h, user, target, requestAsUser(h, user, "MKCOL", target, "", header))
		}
		if rr := requestAsUser(h, user, "MKCOL", "/dav/addressbooks/9/", "", header); rr.Code != http.StatusBadRequest || rr.Header().Get("Allow") != "" {
			t.Errorf("MKCOL of another user's book with %v = %d with Allow %q, want 400 as for a missing one", header, rr.Code, rr.Header().Get("Allow"))
		}
	}
	if len(books.books) != 2 {
		t.Fatalf("books = %v, want none created", books.books)
	}
}

// mkcolResponseStatuses reads the DAV:mkcol-response of a refused extended
// MKCOL (RFC 5689 §3) as the status each property was answered with.
func mkcolResponseStatuses(t *testing.T, rr *httptest.ResponseRecorder) map[xml.Name]string {
	t.Helper()
	var body struct {
		XMLName  xml.Name
		Propstat []struct {
			Prop struct {
				Properties []struct{ XMLName xml.Name } `xml:",any"`
			} `xml:"DAV: prop"`
			Status string `xml:"DAV: status"`
		} `xml:"DAV: propstat"`
	}
	if err := xml.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("response body %q: %v", rr.Body.String(), err)
	}
	if body.XMLName != (xml.Name{Space: "DAV:", Local: "mkcol-response"}) {
		t.Fatalf("response root = %v, want DAV:mkcol-response: %s", body.XMLName, rr.Body.String())
	}
	statuses := map[xml.Name]string{}
	for _, propstat := range body.Propstat {
		for _, property := range propstat.Prop.Properties {
			statuses[property.XMLName] = propstat.Status
		}
	}
	return statuses
}

// propfindDisplayName is the DAV:displayname a depth-0 PROPFIND of target
// reports, failing unless it reports one with 200.
func propfindDisplayName(t *testing.T, h *DavServer, user *store.User, target string) string {
	t.Helper()
	rr := requestAsUser(h, user, "PROPFIND", target, `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:propfind>`, map[string]string{"Depth": "0"})
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND %s = %d: %s", target, rr.Code, rr.Body.String())
	}
	var body struct {
		Responses []struct {
			Propstat []struct {
				DisplayName *string `xml:"DAV: prop>displayname"`
				Status      string  `xml:"DAV: status"`
			} `xml:"DAV: propstat"`
		} `xml:"DAV: response"`
	}
	if err := xml.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("PROPFIND body %q: %v", rr.Body.String(), err)
	}
	for _, response := range body.Responses {
		for _, propstat := range response.Propstat {
			if propstat.DisplayName != nil && strings.Contains(propstat.Status, " 200 ") {
				return *propstat.DisplayName
			}
		}
	}
	t.Fatalf("PROPFIND %s reports no displayname: %s", target, rr.Body.String())
	return ""
}

// An address book is created at its Request-URI, which its segment names,
// and DAV:displayname is a property of it stored apart from that name, as
// DAVx5 creates one: MKCOL /<uuid>/ with the user's label. The book answers
// at /<uuid>/ with that display name, and a PROPPATCH of the display name
// keeps its URL (RFC 4918 §9.3, RFC 5689 §3).
func TestMkcolStoresTheDisplayNameApartFromTheRequestURI(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})
	assertAddressBookDisplayNameLifecycle(t, h, user, func() []store.AddressBook {
		listed, _ := books.listByUser(user.ID)
		return listed
	})
}

// assertAddressBookDisplayNameLifecycle runs the DAVx5-shaped creation and
// the reviewer's sequence against h:
//   - MKCOL /<uuid>/ with DAV:displayname "Family" creates the book at
//     /<uuid>/, which PROPFIND reports as "Family";
//   - a PROPPATCH of its display name answers at the same URL afterwards;
//   - MKCOL /A with display name B creates A, and MKCOL /A with C is 405;
//   - a PROPPATCH removing A's display name shows it by its name again.
func assertAddressBookDisplayNameLifecycle(t *testing.T, h *DavServer, user *store.User, stored func() []store.AddressBook) {
	t.Helper()
	const uuid = "3f0e9c1a-8b7d-4c2e-9f61-5a4b3c2d1e0f"
	target := "/dav/addressbooks/" + uuid + "/"
	if rr := requestAsUser(h, user, "MKCOL", target, mkcolDisplayNameBody("Family"), nil); rr.Code != http.StatusCreated {
		t.Fatalf("MKCOL %s = %d, want 201: %s", target, rr.Code, rr.Body.String())
	}
	if got := propfindDisplayName(t, h, user, target); got != "Family" {
		t.Fatalf("displayname at %s = %q, want Family", target, got)
	}
	rr := requestAsUser(h, user, "PROPPATCH", target, `<?xml version="1.0" encoding="utf-8"?><D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:displayname>Family and Friends</D:displayname></D:prop></D:set></D:propertyupdate>`, nil)
	if rr.Code != http.StatusMultiStatus || !strings.Contains(rr.Body.String(), "200 OK") {
		t.Fatalf("PROPPATCH displayname = %d: %s", rr.Code, rr.Body.String())
	}
	if got := propfindDisplayName(t, h, user, target); got != "Family and Friends" {
		t.Fatalf("displayname after PROPPATCH = %q, want Family and Friends", got)
	}

	if rr := requestAsUser(h, user, "MKCOL", "/dav/addressbooks/A/", mkcolDisplayNameBody("B"), nil); rr.Code != http.StatusCreated {
		t.Fatalf("MKCOL /A with displayname B = %d, want 201: %s", rr.Code, rr.Body.String())
	}
	assertMappedMkcolRefused(t, h, user, "/dav/addressbooks/A/", requestAsUser(h, user, "MKCOL", "/dav/addressbooks/A/", mkcolDisplayNameBody("C"), nil))
	if got := propfindDisplayName(t, h, user, "/dav/addressbooks/A/"); got != "B" {
		t.Fatalf("displayname at /A = %q, want B", got)
	}
	rr = requestAsUser(h, user, "PROPPATCH", "/dav/addressbooks/A/", `<?xml version="1.0" encoding="utf-8"?><D:propertyupdate xmlns:D="DAV:"><D:remove><D:prop><D:displayname/></D:prop></D:remove></D:propertyupdate>`, nil)
	if rr.Code != http.StatusMultiStatus || !strings.Contains(rr.Body.String(), "200 OK") {
		t.Fatalf("PROPPATCH removing displayname = %d: %s", rr.Code, rr.Body.String())
	}
	if got := propfindDisplayName(t, h, user, "/dav/addressbooks/A/"); got != "A" {
		t.Fatalf("displayname at /A after removing it = %q, want A", got)
	}
	names := map[string]string{}
	for _, book := range stored() {
		names[book.Name] = book.Label()
	}
	if want := map[string]string{uuid: "Family and Friends", "A": "A"}; !maps.Equal(names, want) {
		t.Fatalf("books by name = %v, want %v", names, want)
	}
}

// A DAV:displayname that is empty or white space names nothing a client can
// show, as a PROPPATCH of one is refused: the extended MKCOL is refused 403
// with a DAV:mkcol-response giving the display name 403, as the dead property
// the server does not set there, and the properties it would have set 424 (RFC
// 5689 §3), and nothing is created.
func TestMkcolRefusesABlankDisplayName(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})
	for _, displayName := range []string{"<D:displayname/>", "<D:displayname>  </D:displayname>"} {
		rr := requestAsUser(h, user, "MKCOL", "/dav/addressbooks/D/", `<?xml version="1.0" encoding="utf-8"?><D:mkcol xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav" xmlns:X="urn:example:custom"><D:set><D:prop><D:resourcetype><D:collection/><C:addressbook/></D:resourcetype>`+displayName+`<C:addressbook-description>d</C:addressbook-description><X:note>n</X:note></D:prop></D:set></D:mkcol>`, nil)
		if rr.Code != http.StatusForbidden {
			t.Fatalf("MKCOL with %s = %d, want 403: %s", displayName, rr.Code, rr.Body.String())
		}
		want := map[xml.Name]string{
			{Space: "DAV:", Local: "displayname"}:                                       "HTTP/1.1 403 Forbidden",
			{Space: "DAV:", Local: "resourcetype"}:                                      "HTTP/1.1 424 Failed Dependency",
			{Space: "urn:ietf:params:xml:ns:carddav", Local: "addressbook-description"}: "HTTP/1.1 424 Failed Dependency",
			{Space: "urn:example:custom", Local: "note"}:                                "HTTP/1.1 403 Forbidden",
		}
		if statuses := mkcolResponseStatuses(t, rr); !maps.Equal(statuses, want) {
			t.Fatalf("property statuses with %s = %v, want %v", displayName, statuses, want)
		}
	}
	if len(books.books) != 0 {
		t.Fatalf("books = %v, want none created", books.books)
	}
}

// Every property a refused extended MKCOL sets is answered with its own
// namespace declaration, so the DAV:mkcol-response can encode to far more
// than the body did. It is held to the multistatus byte ceiling: past it the
// request is answered 507 as an oversized multistatus is, never a partial
// DAV:mkcol-response, and nothing is created.
func TestMkcolBlankDisplayNameRefusalIsHeldToTheResponseByteCeiling(t *testing.T) {
	var props strings.Builder
	for i := range 200 {
		fmt.Fprintf(&props, "<X:p%d/>", i)
	}
	body := `<?xml version="1.0" encoding="utf-8"?><D:mkcol xmlns:D="DAV:" xmlns:X="urn:example:a-long-custom-namespace"><D:set><D:prop><D:displayname/>` + props.String() + `</D:prop></D:set></D:mkcol>`
	cfg := &config.Config{}
	cfg.DAV.MaxMultistatusBytes = len(body)
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := NewDavServer(Options{Config: cfg, Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})

	rr := requestAsUser(h, user, "MKCOL", "/dav/addressbooks/D/", body, nil)

	if rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("MKCOL = %d, want 507: %d response bytes", rr.Code, rr.Body.Len())
	}
	if strings.Contains(rr.Body.String(), "mkcol-response") {
		t.Fatalf("byte ceiling returned a partial mkcol-response: %s", rr.Body.String())
	}
	if len(books.books) != 0 {
		t.Fatalf("books = %v, want none created", books.books)
	}
}

// A numeric segment names the address book with that ID. One the requester
// can read is mapped, so MKCOL there is 405 and OPTIONS leaves MKCOL out. One
// that does not exist, or that the requester cannot read, is answered alike,
// so neither discloses another user's book: MKCOL there is 400 for a name no
// address book may take, and OPTIONS keeps MKCOL as for any unmapped path.
func TestMkcolOnANumericSegmentIsMethodNotAllowedOnlyForAVisibleBook(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: "Contacts"},
		9: {ID: 9, UserID: 2, Name: "Private"},
	}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})

	assertMappedMkcolRefused(t, h, user, "/dav/addressbooks/5/", requestAsUser(h, user, "MKCOL", "/dav/addressbooks/5/", "", nil))

	absentAllow := requestAsUser(h, user, http.MethodOptions, "/dav/addressbooks/123/", "", nil).Header().Get("Allow")
	if !slices.Contains(headerTokens(absentAllow), "MKCOL") {
		t.Fatalf("Allow for a missing numeric segment = %q, want MKCOL", absentAllow)
	}
	for _, target := range []string{"/dav/addressbooks/123/", "/dav/addressbooks/9/"} {
		rr := requestAsUser(h, user, "MKCOL", target, "", nil)
		if rr.Code != http.StatusBadRequest || rr.Header().Get("Allow") != "" {
			t.Errorf("MKCOL %s = %d with Allow %q, want 400 without Allow: %s", target, rr.Code, rr.Header().Get("Allow"), rr.Body.String())
		}
		if allow := requestAsUser(h, user, http.MethodOptions, target, "", nil).Header().Get("Allow"); allow != absentAllow {
			t.Errorf("Allow for %s = %q, want %q as for a missing book", target, allow, absentAllow)
		}
	}
	if len(books.books) != 2 {
		t.Fatalf("books = %v, want none created", books.books)
	}
}

// A segment that trims to "." or ".." names no address book and none may take
// it: MKCOL there is 400, not the 405 of a mapped URL, and OPTIONS advertises
// MKCOL as for any unmapped path.
func TestMkcolOnADotSegmentIsABadName(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})
	for _, target := range []string{"/dav/addressbooks/%20../", "/dav/addressbooks/%20./"} {
		rr := requestAsUser(h, user, "MKCOL", target, "", nil)
		if rr.Code != http.StatusBadRequest || rr.Header().Get("Allow") != "" {
			t.Errorf("MKCOL %s = %d with Allow %q, want 400 without Allow: %s", target, rr.Code, rr.Header().Get("Allow"), rr.Body.String())
		}
		if allow := requestAsUser(h, user, http.MethodOptions, target, "", nil).Header().Get("Allow"); !slices.Contains(headerTokens(allow), "MKCOL") {
			t.Errorf("Allow for %s = %q, want MKCOL as for an unmapped path", target, allow)
		}
	}
	if len(books.books) != 0 {
		t.Fatalf("books = %v, want none created", books.books)
	}
}

// Two MKCOLs of one Request-URI race: the second reads /A as unmapped, and
// the first creates A before the second writes. Only the first may create a
// book; the second is refused 405 as a MKCOL of a mapped URL, so /A never
// yields two books.
func TestMkcolLosingTheRaceForItsRequestURIIsMethodNotAllowed(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	racing := &racingAddressBookRepo{AddressBookRepository: books}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: racing, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}, ACLEntries: &fakeACLRepo{}}})
	assertMkcolRaceForTheRequestURI(t, h, user, racing)
}

func assertMkcolRaceForTheRequestURI(t *testing.T, h *DavServer, user *store.User, racing *racingAddressBookRepo) {
	t.Helper()
	var first *httptest.ResponseRecorder
	racing.race = func() { first = requestAsUser(h, user, "MKCOL", "/dav/addressbooks/A/", "", nil) }
	second := requestAsUser(h, user, "MKCOL", "/dav/addressbooks/A/", mkcolDisplayNameBody("A"), nil)
	if first == nil || first.Code != http.StatusCreated {
		t.Fatalf("first MKCOL = %v, want 201", first)
	}
	assertMappedMkcolRefused(t, h, user, "/dav/addressbooks/A/", second)
	stored, err := racing.AddressBookRepository.ListByUser(context.Background(), user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 || stored[0].Name != "A" {
		t.Fatalf("books = %#v, want only A", stored)
	}
}

// A Request-URI segment and a display name that differ only in the white
// space the names are trimmed of name one pending path. Its locks are the
// new book's once, not two sets of pending locks that were never checked
// against each other.
func TestMkcolWhoseDisplayNameSpellsItsTrimmedSegmentTakesItsLocks(t *testing.T) {
	h, locks := withdrawnLockServer()
	token := lockFor(t, h, "/dav/addressbooks/A/", "0", exclusiveWriteLockBody)
	rr := withdrawnLockRequest(h, "MKCOL", "/dav/addressbooks/%20A/", mkcolDisplayNameBody("A"), map[string]string{
		"If": "</dav/addressbooks/A/> (<" + token + ">)",
	})
	if rr.Code != http.StatusCreated {
		t.Fatalf("MKCOL = %d, want 201: %s", rr.Code, rr.Body.String())
	}
	var created *store.AddressBook
	for _, book := range h.store.AddressBooks.(*fakeAddressBookRepo).books {
		if book.Name == "A" {
			created = book
		}
	}
	if created == nil {
		t.Fatal("no address book named A was created")
	}
	if want := collectionResourcePath(addressBookPrefix, created.ID); locks.locks[token] == nil || locks.locks[token].ResourcePath != want {
		t.Fatalf("lock = %#v, want it moved to %s", locks.locks[token], want)
	}
}
