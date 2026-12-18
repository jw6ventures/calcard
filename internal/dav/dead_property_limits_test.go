package dav

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

const (
	allpropBody  = `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`
	propnameBody = `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`
)

// storedDeadPropertyServer serves user 1's calendar 1, whose collection
// stores the dead properties named by names -- each in namespace ns, with
// an empty value -- as a store holding data written before the quotas would.
func storedDeadPropertyServer(ns string, names []string) (*DavServer, *store.User, *fakeDeadPropertyRepo) {
	calendar := &store.Calendar{ID: 1, UserID: 1, Name: "Work"}
	stored := make(map[string]store.DeadProperty, len(names))
	for _, local := range names {
		stored[ns+"\x00"+local] = store.DeadProperty{ResourcePath: "/dav/calendars/1", NamespaceURI: ns, LocalName: local}
	}
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{"/dav/calendars/1": stored}}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars:      &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: calendar}},
		Events:         &fakeEventRepo{events: map[string]*store.Event{}},
		DeadProperties: dead,
	}})
	return h, &store.User{ID: 1, PrimaryEmail: "owner@example.com"}, dead
}

func numberedNames(count int) []string {
	names := make([]string, count)
	for i := range names {
		names[i] = fmt.Sprintf("p%05d", i)
	}
	return names
}

// An empty dead property stores no value octets, yet each is a row read and
// a property the answer renders. DAV:allprop and DAV:propname read a
// resource's dead properties a page of rows at a time, each page charged to
// the multistatus budget before the next is read: thousands of them under a
// ceiling they cannot fit answer 507 having read about as many as the ceiling
// holds and at most a page more, never the whole set in one read; under one
// they fit, every one is answered, still a page at a time.
func TestManyEmptyDeadPropertiesAreReadAPageAtATime(t *testing.T) {
	const ns, count, maxBytes = "urn:x", 5000, 64 << 10
	rendered := len(`<p00000 xmlns="urn:x"></p00000>`)
	for _, tc := range []struct{ name, body string }{{"allprop", allpropBody}, {"propname", propnameBody}} {
		t.Run(tc.name, func(t *testing.T) {
			h, user, dead := storedDeadPropertyServer(ns, numberedNames(count))
			h.cfg = byteBudgetConfig(maxBytes)
			if rr := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", tc.body); rr.Code != http.StatusInsufficientStorage {
				t.Fatalf("status = %d, want 507 for %d properties past a %d-octet ceiling: %.300s", rr.Code, count, maxBytes, rr.Body.String())
			}
			if dead.largestPageRows > store.DeadPropertyPageRows {
				t.Fatalf("one read returned %d properties, past the %d-row page", dead.largestPageRows, store.DeadPropertyPageRows)
			}
			if limit := maxBytes/rendered + store.DeadPropertyPageRows; dead.pagedRows > limit {
				t.Fatalf("read %d properties before refusing, past the %d the ceiling and one page hold", dead.pagedRows, limit)
			}

			h, user, dead = storedDeadPropertyServer(ns, numberedNames(count))
			h.cfg = byteBudgetConfig(1 << 20)
			member := decodeMultistatus(t, serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", tc.body)).responseForHref(t, "/dav/calendars/1/")
			member.assertPropStatus(t, qn(ns, "p00000"), http.StatusOK)
			member.assertPropStatus(t, qn(ns, fmt.Sprintf("p%05d", count-1)), http.StatusOK)
			if dead.pagedRows != count || dead.largestPageRows != store.DeadPropertyPageRows {
				t.Fatalf("read %d properties in pages of at most %d, want all %d in pages of %d", dead.pagedRows, dead.largestPageRows, count, store.DeadPropertyPageRows)
			}
		})
	}
}

// A page is capped by the octets it transfers -- names as well as values --
// so long-named empty properties cost what their names do: under a ceiling
// they pass, no read returns more than the ceiling's worth of them.
func TestLongNamedDeadPropertiesAreChargedTheirNames(t *testing.T) {
	const count, maxBytes = 40, 16 << 10
	ns := "urn:example:" + strings.Repeat("n", 1000)
	for _, tc := range []struct{ name, body string }{{"allprop", allpropBody}, {"propname", propnameBody}} {
		t.Run(tc.name, func(t *testing.T) {
			h, user, dead := storedDeadPropertyServer(ns, numberedNames(count))
			h.cfg = byteBudgetConfig(maxBytes)
			if rr := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", tc.body); rr.Code != http.StatusInsufficientStorage {
				t.Fatalf("status = %d, want 507: %.300s", rr.Code, rr.Body.String())
			}
			if dead.largestPageBytes > maxBytes {
				t.Fatalf("one read transferred %d octets, past the %d-octet ceiling", dead.largestPageBytes, maxBytes)
			}
		})
	}
}

// DAV:propname renders a dead property in a namespace the answer abbreviates
// -- here CalendarServer's -- under its short prefix, and the read charges it
// the same: a store.MaxDeadPropertiesPerResource of short names whose
// propname answer fits a 32 KiB ceiling is answered whole, not refused on
// what the names would cost each carrying its own namespace declaration.
func TestPropnameChargesAbbreviatedNamespacesAsRendered(t *testing.T) {
	const ns, maxBytes = "http://calendarserver.org/ns/", 32 << 10
	h, user, _ := storedDeadPropertyServer(ns, numberedNames(store.MaxDeadPropertiesPerResource))
	h.cfg = byteBudgetConfig(maxBytes)
	rr := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", propnameBody)
	if rr.Code != http.StatusMultiStatus || rr.Body.Len() > maxBytes {
		t.Fatalf("status = %d with %d octets, want a 207 within the %d-octet ceiling: %.300s", rr.Code, rr.Body.Len(), maxBytes, rr.Body.String())
	}
	member := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	member.assertPropStatus(t, qn(ns, "p00000"), http.StatusOK)
	member.assertPropStatus(t, qn(ns, fmt.Sprintf("p%05d", store.MaxDeadPropertiesPerResource-1)), http.StatusOK)
}

// proppatchDeadPropertyServer serves user 1's calendar 1 holding one event,
// "event", for PROPPATCH; dead is the dead property store.
func proppatchDeadPropertyServer(dead *fakeDeadPropertyRepo) (*DavServer, *store.User) {
	h := NewDavServer(Options{Store: &store.Store{
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: {ID: 1, UserID: 1, Name: "Work"}}},
		Events: &fakeEventRepo{events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", ResourceName: "event"},
		}},
		DeadProperties: dead,
	}})
	return h, &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
}

// RFC 4918 §9.2.1 answers a property the server lacks the space to record
// with 507 (Insufficient Storage), and every other instruction of the atomic
// update with 424 (Failed Dependency). A dead property named in more than
// store.MaxDeadPropertyNameBytes, or one that would take the resource past
// store.MaxDeadPropertiesPerResource, is refused so, and nothing is stored.
// Only the properties that add to what the resource stores past the quota
// are the ones refused for space: replacing a value it already holds, at
// the count quota, adds no property and fails with 424 alone.
func TestProppatchRefusesDeadPropertiesPastTheQuotas(t *testing.T) {
	long := strings.Repeat("l", store.MaxDeadPropertyNameBytes)
	patch := func(props string) string {
		return `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop>` + props + `</D:prop></D:set></D:propertyupdate>`
	}

	t.Run("name", func(t *testing.T) {
		dead := &fakeDeadPropertyRepo{}
		h, user := proppatchDeadPropertyServer(dead)
		rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "", patch(`<X:ok>v</X:ok><X:`+long+`/>`))
		response := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics")
		response.assertPropstatNames(t, http.StatusInsufficientStorage, qn("urn:x", long))
		response.assertPropstatNames(t, http.StatusFailedDependency, qn("urn:x", "ok"))
		if len(dead.properties["/dav/calendars/1/event"]) != 0 {
			t.Fatalf("refused PROPPATCH stored %v", dead.properties)
		}
		// A name within the bound is stored.
		rr = serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "", patch(`<X:`+long[len("urn:x"):]+`/>`))
		decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics").assertPropstatNames(t, http.StatusOK, qn("urn:x", long[len("urn:x"):]))
	})

	t.Run("count", func(t *testing.T) {
		stored := map[string]store.DeadProperty{}
		for _, local := range numberedNames(store.MaxDeadPropertiesPerResource) {
			stored["urn:x\x00"+local] = store.DeadProperty{ResourcePath: "/dav/calendars/1/event", NamespaceURI: "urn:x", LocalName: local}
		}
		dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{"/dav/calendars/1/event": stored}}
		h, user := proppatchDeadPropertyServer(dead)
		rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "",
			`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop><X:p00000>replaced</X:p00000><X:extra/></D:prop></D:set><D:remove><D:prop><X:p00001/></D:prop></D:remove><D:set><D:prop><X:another/></D:prop></D:set></D:propertyupdate>`)
		response := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics")
		response.assertPropstatNames(t, http.StatusInsufficientStorage, qn("urn:x", "extra"), qn("urn:x", "another"))
		response.assertPropstatNames(t, http.StatusFailedDependency, qn("urn:x", "p00000"), qn("urn:x", "p00001"))
		after := dead.properties["/dav/calendars/1/event"]
		if len(after) != store.MaxDeadPropertiesPerResource || after["urn:x\x00p00000"].InnerXML != "" {
			t.Fatalf("refused PROPPATCH changed the stored properties: %d stored, p00000 = %q", len(after), after["urn:x\x00p00000"].InnerXML)
		}
		// At the quota, replacing a value and trading one property for
		// another are within it.
		rr = serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "",
			`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop><X:p00000>replaced</X:p00000></D:prop></D:set><D:remove><D:prop><X:p00001/></D:prop></D:remove><D:set><D:prop><X:extra/></D:prop></D:set></D:propertyupdate>`)
		decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics").assertNoPropstatWithStatus(t, http.StatusInsufficientStorage)
	})

	t.Run("count, existing set to its value", func(t *testing.T) {
		stored := map[string]store.DeadProperty{}
		for _, local := range numberedNames(store.MaxDeadPropertiesPerResource) {
			stored["urn:x\x00"+local] = store.DeadProperty{ResourcePath: "/dav/calendars/1/event", NamespaceURI: "urn:x", LocalName: local, InnerXML: "same"}
		}
		dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{"/dav/calendars/1/event": stored}}
		h, user := proppatchDeadPropertyServer(dead)
		rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "", patch(`<X:p00000>same</X:p00000><X:extra/>`))
		response := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics")
		response.assertPropstatNames(t, http.StatusInsufficientStorage, qn("urn:x", "extra"))
		response.assertPropstatNames(t, http.StatusFailedDependency, qn("urn:x", "p00000"))
		if len(dead.properties["/dav/calendars/1/event"]) != store.MaxDeadPropertiesPerResource {
			t.Fatalf("refused PROPPATCH changed the stored properties: %d stored", len(dead.properties["/dav/calendars/1/event"]))
		}
	})
}

// RFC 4791 §5.3.1 answers a MKCALENDAR body's failed property instructions
// as PROPPATCH does. A dead property named past store.MaxDeadPropertyNameBytes
// is refused with 507 before the collection is created.
func TestMkcalendarRefusesADeadPropertyNamedPastTheQuota(t *testing.T) {
	calendars := &fakeCalendarRepo{calendars: map[int64]*store.Calendar{}}
	h := NewDavServer(Options{Store: &store.Store{Calendars: calendars, Events: &fakeEventRepo{events: map[string]*store.Event{}}, DeadProperties: &fakeDeadPropertyRepo{}}})
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	long := strings.Repeat("l", store.MaxDeadPropertyNameBytes)
	rr := serveDirectAs(h, user, "MKCALENDAR", "/dav/calendars/team/", "",
		`<C:mkcalendar xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:x"><D:set><D:prop><D:displayname>Team</D:displayname><X:`+long+`/></D:prop></D:set></C:mkcalendar>`)
	response := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/team")
	response.assertPropstatNames(t, http.StatusInsufficientStorage, qn("urn:x", long))
	response.assertPropstatNames(t, http.StatusFailedDependency, qn("DAV:", "displayname"))
	if len(calendars.calendars) != 0 {
		t.Fatalf("refused MKCALENDAR created %v", calendars.calendars)
	}
}

// A collection COPY refused for a member's dead properties names that member
// under the collection as the request named it, not under the numeric path
// the store keys its state by, so a client can tell which member it was.
func TestCollectionCopyQuotaFailureNamesMembersAsRequested(t *testing.T) {
	rr := httptest.NewRecorder()
	writeCalendarCollectionCopyQuotaFailure(rr, "/dav/calendars/17", "/dav/calendars/work/", &store.DeadPropertyCopyQuotaError{
		SourcePaths: []string{"/dav/calendars/17/crowded"},
	})
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	if got := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/work/crowded.ics").Status; !strings.Contains(got, "507") {
		t.Fatalf("crowded member status = %q, want 507: %s", got, rr.Body.String())
	}
	// RFC 4918 §14.5: a DAV:error names at least one condition, and a 507
	// for space has none.
	if strings.Contains(rr.Body.String(), "D:error") {
		t.Fatalf("207 = %s, want no DAV:error for a failure without a condition", rr.Body.String())
	}
}

// renamingBody is a PROPPATCH body during whose upload another client changes
// the collection: rename runs at the first read.
type renamingBody struct {
	io.Reader
	rename func()
}

func (b *renamingBody) Read(p []byte) (int, error) {
	if b.rename != nil {
		b.rename()
		b.rename = nil
	}
	return b.Reader.Read(p)
}

// A PROPPATCH is authorized before its body is uploaded, but writes from the
// collection as it stands after the upload: a rename another client made
// meanwhile is kept, not overwritten with the name read before the body.
func TestProppatchKeepsAChangeMadeDuringItsUpload(t *testing.T) {
	h, user := proppatchDeadPropertyServer(&fakeDeadPropertyRepo{})
	calendars := h.store.Calendars.(*fakeCalendarRepo)
	const patch = `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop><X:note>n</X:note></D:prop></D:set></D:propertyupdate>`
	body := &renamingBody{Reader: strings.NewReader(patch), rename: func() {
		if err := calendars.UpdateProperties(context.Background(), 1, store.CalendarProperties{Name: "Renamed"}); err != nil {
			t.Errorf("rename: %v", err)
		}
	}}
	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", body)
	req.ContentLength = int64(len(patch))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("PROPPATCH = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	if got := calendars.calendars[1].Name; got != "Renamed" {
		t.Fatalf("calendar name = %q, want the rename made during the upload kept", got)
	}
}

// A PROPPATCH names an address book by name, and while its body uploads the
// name passes to another book, one locked by a lock the request does not
// submit. The update was authorized and checked against the book the name
// named before, so it writes neither: it is refused 409 as the state change
// it lost to, as a PUT retry finding its collection rebound is.
func TestProppatchRefusesTheBookItsNamePassedToDuringUpload(t *testing.T) {
	user := &store.User{ID: 1}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: "Contacts"},
		6: {ID: 6, UserID: 1, Name: "Work"},
	}}
	locks := &fakeLockRepo{locks: map[string]*store.Lock{
		"opaquelocktoken:held": {
			Token: "opaquelocktoken:held", ResourcePath: "/dav/addressbooks/6", UserID: user.ID,
			LockScope: "exclusive", LockType: "write", Depth: "0", ExpiresAt: time.Now().Add(time.Hour),
		},
	}}
	h := &DavServer{store: &store.Store{AddressBooks: books, Locks: locks}}
	const patch = `<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:set><D:prop><C:addressbook-description>changed</C:addressbook-description></D:prop></D:set></D:propertyupdate>`
	body := &renamingBody{Reader: strings.NewReader(patch), rename: func() {
		books.books[5].Name = "Old"
		books.books[6].Name = "Contacts"
	}}
	req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/Contacts/", body)
	req.ContentLength = int64(len(patch))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	if rr.Code != http.StatusConflict {
		t.Fatalf("PROPPATCH = %d, want 409 for the name now naming another book: %s", rr.Code, rr.Body.String())
	}
	if books.books[5].Description != nil || books.books[6].Description != nil {
		t.Fatal("a refused PROPPATCH changed a book's description")
	}
}
