package dav

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// memberIdentityServer serves user 1's calendar 1 ("Work", slug "work") and
// address book 5 ("Contacts"), both empty.
func memberIdentityServer() (*DavServer, *store.User) {
	slug := "work"
	cal := store.Calendar{ID: 1, UserID: 1, Name: "Work", Slug: &slug, UpdatedAt: store.Now()}
	calendars := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{{Calendar: cal, Editor: true}},
		calendars:  map[int64]*store.Calendar{1: &cal},
	}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: store.Now()},
	}}
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	return &DavServer{store: &store.Store{
		Calendars:         calendars,
		Events:            events,
		CalendarTransfers: events,
		AddressBooks:      books,
		Contacts:          &fakeContactRepo{contacts: map[string]*store.Contact{}},
	}}, &store.User{ID: 1}
}

// putMember PUTs a minimal object with uid to target, choosing the media type
// by the collection the target names.
func putMember(h *DavServer, user *store.User, target, uid string) *httptest.ResponseRecorder {
	if strings.HasPrefix(target, addressBookPrefix) {
		return putVCardAs(h, user, target, buildVCard("3.0", "UID:"+uid, "FN:"+uid), nil)
	}
	return serveDirect(h.Put, user, newCalendarPutRequest(target, strings.NewReader(buildCalendarObject(buildVEvent(uid)))))
}

const getetagPropfind = `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:getetag/></d:prop></d:propfind>`

// listedHrefs is every href a strict Depth 1 PROPFIND of collection reports.
func listedHrefs(t *testing.T, h *DavServer, user *store.User, collection string) []string {
	t.Helper()
	rr := serveDirectAs(h.Propfind, user, "PROPFIND", collection, "1", getetagPropfind)
	assertStrictMultistatus(t, rr.Body.Bytes(), []xml.Name{davQN("getetag")})
	return decodeMultistatus(t, rr).hrefs()
}

// RFC 4918 §9.7.1 creates the resource at the Request-URI, and RFC 6352 §6.3.2
// and RFC 4791 §5.3.2 leave the name to the client. A member's href is its
// name with the collection's own extension, so a name ending in that
// extension is listed as it was written, and any other name -- with no
// extension, another one, or the collection's in another case -- is listed
// with the extension appended and announced by the 201's Location (RFC 9110
// §15.3.2). No other dot in the name is lost.
func TestMemberNamesKeepEveryDotButTheCollectionExtension(t *testing.T) {
	for _, test := range []struct {
		target, listed string
	}{
		{target: "/dav/calendars/1/event.ics", listed: "/dav/calendars/1/event.ics"},
		{target: "/dav/calendars/1/uid@host.example.com", listed: "/dav/calendars/1/uid@host.example.com.ics"},
		{target: "/dav/calendars/1/abc.txt", listed: "/dav/calendars/1/abc.txt.ics"},
		{target: "/dav/calendars/1/event-no-extension", listed: "/dav/calendars/1/event-no-extension.ics"},
		{target: "/dav/calendars/1/abc.ICS", listed: "/dav/calendars/1/abc.ics"},
		{target: "/dav/addressbooks/5/alice.vcf", listed: "/dav/addressbooks/5/alice.vcf"},
		{target: "/dav/addressbooks/5/alice@example.com", listed: "/dav/addressbooks/5/alice@example.com.vcf"},
		{target: "/dav/addressbooks/5/abc", listed: "/dav/addressbooks/5/abc.vcf"},
		{target: "/dav/addressbooks/5/alice.VCF", listed: "/dav/addressbooks/5/alice.vcf"},
	} {
		t.Run(test.target, func(t *testing.T) {
			h, user := memberIdentityServer()
			put := putMember(h, user, test.target, "uid-1")
			if put.Code != http.StatusCreated {
				t.Fatalf("PUT %s = %d, want 201: %s", test.target, put.Code, put.Body.String())
			}
			wantLocation := test.listed
			if test.listed == test.target {
				wantLocation = ""
			}
			if got := put.Header().Get("Location"); got != wantLocation {
				t.Errorf("PUT %s Location = %q, want %q", test.target, got, wantLocation)
			}
			collection := test.target[:strings.LastIndex(test.target, "/")+1]
			if listed := listedHrefs(t, h, user, collection); !slices.Contains(listed, test.listed) {
				t.Errorf("Depth 1 listing of %s = %v, want it to name %s", collection, listed, test.listed)
			}
			for _, href := range []string{test.target, test.listed} {
				if rr := serveDirectAs(h.Get, user, http.MethodGet, href, "", ""); rr.Code != http.StatusOK {
					t.Errorf("GET %s = %d, want 200", href, rr.Code)
				}
			}
		})
	}
}

// RFC 4918 §8.3 and RFC 6352 §6.3.2: two names that differ in a dot-separated
// part other than the collection's extension name two resources, so each PUT
// creates its own and neither answers for the other.
func TestMemberNamesDifferingAfterADotAreDifferentResources(t *testing.T) {
	for _, pair := range [][2]string{
		{"/dav/addressbooks/5/alice@example.com", "/dav/addressbooks/5/alice@example.org"},
		{"/dav/calendars/1/x.txt", "/dav/calendars/1/x.dat"},
		{"/dav/calendars/1/uid@host.example.com", "/dav/calendars/1/uid@host.example.org"},
	} {
		t.Run(pair[0], func(t *testing.T) {
			h, user := memberIdentityServer()
			for i, target := range pair {
				if rr := putMember(h, user, target, "uid-"+string(rune('a'+i))); rr.Code != http.StatusCreated {
					t.Fatalf("PUT %s = %d, want 201: %s", target, rr.Code, rr.Body.String())
				}
			}
			for i, target := range pair {
				get := serveDirectAs(h.Get, user, http.MethodGet, target, "", "")
				if want := "UID:uid-" + string(rune('a'+i)); get.Code != http.StatusOK || !strings.Contains(get.Body.String(), want) {
					t.Errorf("GET %s = %d, want 200 carrying %s: %s", target, get.Code, want, get.Body.String())
				}
			}
		})
	}
}

// Deliberate deviation from RFC 6352 §6.3.2, which makes alice.txt a URL of
// its own: a member stored as alice -- by a PUT to alice.vcf now, or to
// alice.txt by a release that stripped every extension -- answers at
// alice.txt while no member is named alice.txt, so a URL a client wrote a
// member to before names it still (resolveMemberName). A member stored under
// alice.txt itself takes that URL over.
func TestAnotherExtensionNamesTheMemberStoredWithoutOneUntilItsOwnNameExists(t *testing.T) {
	h, user := memberIdentityServer()
	if rr := putMember(h, user, "/dav/addressbooks/5/alice.vcf", "alice"); rr.Code != http.StatusCreated {
		t.Fatalf("PUT alice.vcf = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/addressbooks/5/alice.txt", "", ""); !strings.Contains(rr.Body.String(), "UID:alice") {
		t.Errorf("GET alice.txt = %d, want the member stored as alice: %s", rr.Code, rr.Body.String())
	}
	if rr := putMember(h, user, "/dav/addressbooks/5/alice.txt.vcf", "alice-txt"); rr.Code != http.StatusCreated {
		t.Fatalf("PUT alice.txt.vcf = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/addressbooks/5/alice.txt", "", ""); !strings.Contains(rr.Body.String(), "UID:alice-txt") {
		t.Errorf("GET alice.txt = %d, want the member stored as alice.txt: %s", rr.Code, rr.Body.String())
	}
}

// RFC 4918 §9.1 and §8.3: a PROPFIND or an object-target REPORT names the
// resource the Request-URI names by that URI, however the server lists it.
func TestObjectRequestsAnswerAtTheRequestURI(t *testing.T) {
	for _, test := range []struct {
		name, method, target, depth, body string
	}{
		{name: "PROPFIND address object", method: "PROPFIND", target: "/dav/addressbooks/5/abc", depth: "0", body: getetagPropfind},
		{name: "PROPFIND calendar object", method: "PROPFIND", target: "/dav/calendars/1/abc", depth: "0", body: getetagPropfind},
		{name: "addressbook-query on the object", method: "REPORT", target: "/dav/addressbooks/5/abc", depth: "0", body: addressbookQuery(getetagProp, anyFNFilter)},
		{name: "calendar-query on the object", method: "REPORT", target: "/dav/calendars/1/abc", depth: "0", body: `<?xml version="1.0" encoding="utf-8"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR"/></C:filter></C:calendar-query>`},
	} {
		t.Run(test.name, func(t *testing.T) {
			h, user := memberIdentityServer()
			if rr := putMember(h, user, test.target, "abc"); rr.Code != http.StatusCreated {
				t.Fatalf("PUT %s = %d: %s", test.target, rr.Code, rr.Body.String())
			}
			handler := h.Propfind
			if test.method == "REPORT" {
				handler = h.Report
			}
			rr := serveDirectAs(handler, user, test.method, test.target, test.depth, test.body)
			assertStrictMultistatus(t, rr.Body.Bytes(), []xml.Name{davQN("getetag")})
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, test.target)
			ms.responseForHref(t, test.target).assertPropstatNames(t, http.StatusOK, davQN("getetag"))
		})
	}
}
