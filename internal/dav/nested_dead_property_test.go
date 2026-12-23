package dav

import (
	"encoding/xml"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4918 §4.3 keeps a dead property's value as it was set. An element of the
// value may bear the property's own name, or its parent's, and closes only
// itself: PROPFIND and DAV:expand-property both answer the value whole, with
// each DAV:href in it expanded.
func TestNestedSameNameElementsSurviveInDeadProperties(t *testing.T) {
	const (
		value = `<X:a><X:a>one</X:a><X:a><X:a><D:href>/dav/calendars/1/event.ics</D:href></X:a></X:a><X:b>two</X:b></X:a>`
		patch = `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop>` + value + `<X:after>kept</X:after></D:prop></D:set></D:propertyupdate>`
	)
	name := qn("urn:x", "a")
	user := &store.User{ID: 1}
	h := allowProbeServer()
	h.store.DeadProperties = &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{}}
	decodeMultistatus(t, serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/", "", patch)).
		responseForHref(t, "/dav/calendars/1/").assertPropstatNames(t, http.StatusOK, name, qn("urn:x", "after"))

	assertShape := func(t *testing.T, a davElement) davElement {
		t.Helper()
		if got, want := qnList(a.childNames()), qnList([]xml.Name{name, name, qn("urn:x", "b")}); got != want {
			t.Fatalf("children = %s, want %s", got, want)
		}
		if a.Children[0].Text != "one" || a.Children[2].Text != "two" {
			t.Fatalf("values = %q and %q, want one and two", a.Children[0].Text, a.Children[2].Text)
		}
		return assertSoleChild(t, a.Children[1], name)
	}

	propfind := decodeMultistatus(t, serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", propfindSelectorBody("<X:a/><X:after/>"))).responseForHref(t, "/dav/calendars/1/")
	propfind.assertPropValue(t, qn("urn:x", "after"), http.StatusOK, "kept")
	assertSoleHref(t, assertShape(t, propfind.assertPropStatus(t, name, http.StatusOK)), "/dav/calendars/1/event.ics")

	expand := serveDirectAs(h, user, "REPORT", "/dav/calendars/1/", "0", `<D:expand-property xmlns:D="DAV:"><D:property name="a" namespace="urn:x"><D:property name="getetag"/></D:property></D:expand-property>`)
	a := decodeMultistatus(t, expand).responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, name, http.StatusOK)
	member := responseFromElement(t, assertSoleChild(t, assertShape(t, a), davQN("response")))
	member.assertHref(t, "/dav/calendars/1/event.ics")
	member.assertPropstatNames(t, http.StatusOK, davQN("getetag"))
}
