package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4918 §9.1: DAV:propname answers the names of a resource's properties
// and none of their values, so the dead properties are read by name alone:
// however large the stored values, none is read.
func TestPropnameReadsNoDeadPropertyValues(t *testing.T) {
	h, user, dead := deadPropertyMemberServer(8, 64<<10)
	h.cfg = byteBudgetConfig(16 << 10)
	ms := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, "PROPFIND", "/dav/calendars/1/", "1",
		`<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`))
	member := ms.responseForHref(t, "/dav/calendars/1/event-001.ics")
	member.assertPropStatus(t, qn("urn:example:custom", "note"), http.StatusOK)
	member.assertPropStatus(t, qn("urn:example:custom", "other"), http.StatusOK)
	if dead.returnedBytes != 0 || len(dead.selectedNames) != 0 {
		t.Fatalf("propname read %d octets of dead property values over %d value reads, want none", dead.returnedBytes, len(dead.selectedNames))
	}
	if dead.namesCalls == 0 {
		t.Fatal("propname did not read the dead property names")
	}
}

const expandNoteBody = `<?xml version="1.0" encoding="utf-8"?>
<D:expand-property xmlns:D="DAV:">
  <D:property name="note" namespace="urn:example:custom">
    <D:property name="getetag" namespace="DAV:"/>
  </D:property>
</D:expand-property>`

// RFC 3253 §3.8 replaces the hrefs in an expanded property with responses, so
// the stored values the report expands are not what it answers with and are
// not charged as the answer is. They are read against a budget of their own,
// the multistatus ceiling: a report whose expanded values pass it is refused
// with 507 having read no more than the ceiling of them, rather than reading
// every one.
func TestExpandPropertyBoundsTheDeadPropertyValuesItExpands(t *testing.T) {
	const maxBytes = 256 << 10
	h, user, dead := deadPropertyMemberServer(64, 64<<10)
	h.cfg = byteBudgetConfig(maxBytes)
	if rr := serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "infinity", expandNoteBody); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 for expanded values past the ceiling: %.300s", rr.Code, rr.Body.String())
	}
	if dead.returnedBytes > maxBytes {
		t.Fatalf("dead property values read = %d octets, past the %d-octet ceiling", dead.returnedBytes, maxBytes)
	}

	// Values that fit are expanded as before.
	h, user, _ = deadPropertyMemberServer(4, 16)
	h.cfg = byteBudgetConfig(maxBytes)
	ms := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "infinity", expandNoteBody))
	ms.responseForHref(t, "/dav/calendars/1/event-001.ics").assertPropValue(t, qn("urn:example:custom", "note"), http.StatusOK, strings.Repeat("n", 16))
}

// A dead property is charged what it renders to in the answer. PROPPATCH
// stores a value as a standalone fragment, declaring the property's default
// namespace on every top-level child, where the answer declares it once, on
// the property element. A property with a long namespace and many small
// children whose rendered answer fits the ceiling is answered, though its
// stored form alone is past it.
func TestDeadPropertyIsChargedItsRenderedSize(t *testing.T) {
	const maxBytes = 16 << 10
	namespace := "urn:example:" + strings.Repeat("n", 240)
	calendar := &store.Calendar{ID: 1, UserID: 1, Name: "Work"}
	dead := &fakeDeadPropertyRepo{}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars:      &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: calendar}},
		Events:         &fakeEventRepo{events: map[string]*store.Event{}},
		DeadProperties: dead,
	}})
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	const children = 200
	patch := `<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><list xmlns="` + namespace + `">` +
		strings.Repeat("<i/>", children) + `</list></D:prop></D:set></D:propertyupdate>`
	if rr := serveDirectAs(h.ServeHTTP, user, "PROPPATCH", "/dav/calendars/1/", "", patch); rr.Code != http.StatusMultiStatus {
		t.Fatalf("PROPPATCH = %d: %s", rr.Code, rr.Body.String())
	}
	stored := dead.properties["/dav/calendars/1"][namespace+"\x00list"].InnerXML
	if len(stored) <= maxBytes {
		t.Fatalf("stored value is %d octets; the test needs it past the %d-octet ceiling", len(stored), maxBytes)
	}

	h.cfg = byteBudgetConfig(maxBytes)
	for _, body := range []string{
		`<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`,
		`<D:propfind xmlns:D="DAV:" xmlns:X="` + namespace + `"><D:prop><X:list/></D:prop></D:propfind>`,
	} {
		rr := serveDirectAs(h.ServeHTTP, user, "PROPFIND", "/dav/calendars/1/", "0", body)
		if rr.Body.Len() > maxBytes {
			t.Fatalf("answer is %d octets, past the %d-octet ceiling", rr.Body.Len(), maxBytes)
		}
		list := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, qn(namespace, "list"), http.StatusOK)
		if len(list.Children) != children {
			t.Fatalf("list rendered %d children, want %d", len(list.Children), children)
		}
	}

	// The rendered size still decides: a ceiling the rendering passes is
	// refused.
	h.cfg = byteBudgetConfig(len(stored) / 64)
	if rr := serveDirectAs(h.ServeHTTP, user, "PROPFIND", "/dav/calendars/1/", "0", `<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d under a %d-octet ceiling, want 507: %.300s", rr.Code, len(stored)/64, rr.Body.String())
	}
}

// RFC 3253 §3.8 answers a property named without nested DAV:property
// elements with its own value, so an expand-property report charges such a
// dead property what it renders to, as PROPFIND does, and only the
// properties it expands against the budget of stored values. Two properties
// each stored in 150 KiB -- PROPPATCH repeats the default namespace on every
// child -- but rendering to far less are answered under a 256 KiB ceiling
// their stored forms together pass.
func TestExpandPropertyChargesUnexpandedDeadPropertiesTheirRenderedSize(t *testing.T) {
	const maxBytes = 256 << 10
	namespace := "urn:example:" + strings.Repeat("n", 240)
	dead := &fakeDeadPropertyRepo{}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars:      &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: {ID: 1, UserID: 1, Name: "Work"}}},
		Events:         &fakeEventRepo{events: map[string]*store.Event{}},
		DeadProperties: dead,
	}})
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	const children = 640
	for _, name := range []string{"first", "second"} {
		patch := `<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><` + name + ` xmlns="` + namespace + `">` +
			strings.Repeat("<i/>", children) + `</` + name + `></D:prop></D:set></D:propertyupdate>`
		if rr := serveDirectAs(h.ServeHTTP, user, "PROPPATCH", "/dav/calendars/1/", "", patch); rr.Code != http.StatusMultiStatus {
			t.Fatalf("PROPPATCH = %d: %s", rr.Code, rr.Body.String())
		}
		if stored := dead.properties["/dav/calendars/1"][namespace+"\x00"+name].InnerXML; len(stored) < 150<<10 {
			t.Fatalf("stored %s is %d octets; the test needs it at least 150 KiB", name, len(stored))
		}
	}

	h.cfg = byteBudgetConfig(maxBytes)
	body := `<D:expand-property xmlns:D="DAV:"><D:property name="first" namespace="` + namespace + `"/><D:property name="second" namespace="` + namespace + `"/></D:expand-property>`
	collection := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "0", body)).responseForHref(t, "/dav/calendars/1/")
	for _, name := range []string{"first", "second"} {
		if list := collection.assertPropStatus(t, qn(namespace, name), http.StatusOK); len(list.Children) != children {
			t.Fatalf("%s rendered %d children, want %d", name, len(list.Children), children)
		}
	}
}
