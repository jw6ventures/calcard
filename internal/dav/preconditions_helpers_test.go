package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// conditionalModified is the Last-Modified of every object a
// conditionalFixture holds, and conditionalCollectionUpdated the update time
// its collections' sync tokens are spelled from.
var (
	conditionalModified          = time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	conditionalCollectionUpdated = time.Date(2026, 11, 2, 8, 30, 0, 0, time.UTC)
)

const conditionalETag = "e1"

// conditionalOwner owns every collection of a conditionalFixture.
var conditionalOwner = &store.User{ID: 1, PrimaryEmail: "owner@example.com"}

// conditionalDomain is one kind of object a conditionalFixture holds:
// "event" in collection, with a second collection to copy and move into.
type conditionalDomain struct {
	name        string
	collection  string
	other       string
	extension   string
	contentType string
	body        func(uid string) string
	// changed is a body for "event" that differs from the stored one.
	changed func() string
}

func (d conditionalDomain) member(name string) string { return d.collection + "/" + name + d.extension }

// lockPath is the state path a lock on the member name is stored at.
func (d conditionalDomain) lockPath(name string) string { return d.collection + "/" + name }

var conditionalDomains = []conditionalDomain{
	{name: "calendar", collection: "/dav/calendars/5", other: "/dav/calendars/7", extension: ".ics", contentType: "text/calendar",
		body:    func(uid string) string { return buildCalendarObject(buildVEvent(uid)) },
		changed: func() string { return buildCalendarObject(buildVEvent("event", "SUMMARY:Changed")) }},
	{name: "address book", collection: "/dav/addressbooks/6", other: "/dav/addressbooks/8", extension: ".vcf", contentType: "text/vcard",
		body:    func(uid string) string { return buildVCard("3.0", "UID:"+uid, "FN:"+uid) },
		changed: func() string { return buildVCard("3.0", "UID:event", "FN:Changed") }},
}

// conditionalFixture serves calendars 5 and 7 and address books 6 and 8, all
// owned by conditionalOwner; 5 and 6 each hold the object "event" with entity
// tag conditionalETag, last modified at conditionalModified.
type conditionalFixture struct {
	h         *DavServer
	calendars *fakeCalendarRepo
	events    *fakeEventRepo
	books     *fakeAddressBookRepo
	contacts  *fakeContactRepo
	locks     *fakeLockRepo
	acl       *fakeACLRepo
}

func newConditionalFixture(locks ...*store.Lock) *conditionalFixture {
	calendar := func(id int64, name string) *store.Calendar {
		return &store.Calendar{ID: id, UserID: conditionalOwner.ID, Name: name, UpdatedAt: conditionalCollectionUpdated}
	}
	book := func(id int64, name string) *store.AddressBook {
		return &store.AddressBook{ID: id, UserID: conditionalOwner.ID, Name: name, UpdatedAt: conditionalCollectionUpdated}
	}
	f := &conditionalFixture{
		calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: calendar(5, "Work"), 7: calendar(7, "Archive")}},
		events: &fakeEventRepo{events: map[string]*store.Event{"5:event": {
			CalendarID: 5, UID: "event", ResourceName: "event", RawICAL: conditionalDomains[0].body("event"),
			ETag: conditionalETag, LastModified: conditionalModified,
		}}},
		books: &fakeAddressBookRepo{books: map[int64]*store.AddressBook{6: book(6, "Contacts"), 8: book(8, "Archive")}},
		contacts: &fakeContactRepo{contacts: map[string]*store.Contact{"6:event": {
			AddressBookID: 6, UID: "event", ResourceName: "event", RawVCard: conditionalDomains[1].body("event"),
			ETag: conditionalETag, LastModified: conditionalModified,
		}}},
		locks: &fakeLockRepo{locks: map[string]*store.Lock{}},
		acl:   &fakeACLRepo{},
	}
	for _, lock := range locks {
		f.locks.locks[lock.Token] = lock
	}
	f.h = NewDavServer(Options{Store: &store.Store{
		Calendars:           f.calendars,
		CalendarState:       &fakeCalendarStateCreator{calendars: f.calendars, locks: f.locks},
		Events:              f.events,
		CalendarTransfers:   f.events,
		CalendarCollections: &lockCheckingCalendarCollectionBackend{locks: f.locks},
		AddressBooks:        f.books,
		Contacts:            f.contacts,
		Locks:               f.locks,
		ACLEntries:          f.acl,
	}})
	return f
}

// serve sends method to target as user through the router, with header.
func (f *conditionalFixture) serveAs(user *store.User, method, target, body string, header map[string]string) *httptest.ResponseRecorder {
	var req *http.Request
	if body == "" {
		req = newDAVRequest(method, target, nil, header)
	} else {
		req = newDAVRequest(method, target, strings.NewReader(body), header)
	}
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	return rr
}

func (f *conditionalFixture) serve(method, target, body string, header map[string]string) *httptest.ResponseRecorder {
	return f.serveAs(conditionalOwner, method, target, body, header)
}

// state describes everything a request could change, so a refused request
// can be shown to have changed nothing.
func (f *conditionalFixture) state() string {
	var parts []string
	for key, event := range f.events.events {
		parts = append(parts, fmt.Sprintf("event %s %s %s", key, event.ETag, event.RawICAL))
	}
	for key, contact := range f.contacts.contacts {
		parts = append(parts, fmt.Sprintf("contact %s %s %s", key, contact.ETag, contact.RawVCard))
	}
	for id, cal := range f.calendars.calendars {
		parts = append(parts, fmt.Sprintf("calendar %d %s", id, cal.Name))
	}
	for id, book := range f.books.books {
		parts = append(parts, fmt.Sprintf("book %d %s", id, book.Name))
	}
	for token, lock := range f.locks.locks {
		parts = append(parts, fmt.Sprintf("lock %s %s %s", token, lock.ResourcePath, lock.ExpiresAt))
	}
	for _, entry := range f.acl.entries {
		parts = append(parts, fmt.Sprintf("ace %+v", entry))
	}
	sort.Strings(parts)
	return strings.Join(parts, "\n")
}

// assertRefusedUnchanged fails unless rr has status want and the fixture is
// in the state before was read in.
func (f *conditionalFixture) assertRefusedUnchanged(t *testing.T, rr *httptest.ResponseRecorder, want int, before string) {
	t.Helper()
	if rr.Code != want {
		t.Fatalf("status = %d, want %d: %s", rr.Code, want, rr.Body.String())
	}
	if after := f.state(); after != before {
		t.Fatalf("a refused request changed state:\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

// heldLock is an hour-long exclusive write lock of conditionalOwner's on
// resourcePath to depth.
func heldLock(token, resourcePath, depth string) *store.Lock {
	return &store.Lock{
		Token: token, ResourcePath: resourcePath, UserID: conditionalOwner.ID, LockScope: "exclusive", LockType: "write",
		Depth: depth, TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
	}
}

func ifHeader(value string) map[string]string { return map[string]string{"If": value} }

// withContentType adds the domain's media type to header, for a PUT.
func (d conditionalDomain) withContentType(header map[string]string) map[string]string {
	merged := map[string]string{"Content-Type": d.contentType}
	for key, value := range header {
		merged[key] = value
	}
	return merged
}

// assertOutcome fails unless rr has status want and, when want refuses the
// request, the fixture is still in the state before was read in.
func (f *conditionalFixture) assertOutcome(t *testing.T, rr *httptest.ResponseRecorder, want int, before string) {
	t.Helper()
	if want >= http.StatusBadRequest {
		f.assertRefusedUnchanged(t, rr, want, before)
		return
	}
	if rr.Code != want {
		t.Fatalf("status = %d, want %d: %s", rr.Code, want, rr.Body.String())
	}
}

// domainMethod is one method sent to one domain's objects.
type domainMethod struct {
	domain conditionalDomain
	method string
}

func (dm domainMethod) String() string { return dm.domain.name + "/" + dm.method }

// domainMethods pairs every conditionalDomain with every method.
func domainMethods(methods ...string) []domainMethod {
	var pairs []domainMethod
	for _, d := range conditionalDomains {
		for _, method := range methods {
			pairs = append(pairs, domainMethod{domain: d, method: method})
		}
	}
	return pairs
}
