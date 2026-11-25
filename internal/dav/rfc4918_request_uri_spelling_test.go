package dav

import (
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// spellingServer is memberIdentityServer with events a and b in calendar 1,
// contact c in address book 5, an empty calendar 2 and address book 6 named
// "My Book" holding contact d.
func spellingServer(t *testing.T) (*DavServer, *store.User) {
	t.Helper()
	h, user := memberIdentityServer()
	h.store.AddressBooks.(*fakeAddressBookRepo).books[6] = &store.AddressBook{ID: 6, UserID: 1, Name: "My Book", UpdatedAt: store.Now()}
	calendars := h.store.Calendars.(*fakeCalendarRepo)
	archive := store.Calendar{ID: 2, UserID: 1, Name: "Archive", UpdatedAt: store.Now()}
	calendars.accessible = append(calendars.accessible, store.CalendarAccess{Calendar: archive, Editor: true})
	calendars.calendars[2] = &archive
	for _, target := range []string{"/dav/calendars/1/a.ics", "/dav/calendars/1/b.ics", "/dav/addressbooks/5/c.vcf", "/dav/addressbooks/6/d.vcf"} {
		if rr := putMember(h, user, target, strings.TrimSuffix(target[strings.LastIndex(target, "/")+1:], ".ics")); rr.Code != http.StatusCreated {
			t.Fatalf("PUT %s = %d: %s", target, rr.Code, rr.Body.String())
		}
	}
	return h, user
}

const (
	calendarQueryGetetag = `<?xml version="1.0" encoding="utf-8"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR"/></C:filter></C:calendar-query>`
	syncOneResult        = `<?xml version="1.0" encoding="utf-8"?><D:sync-collection xmlns:D="DAV:"><D:sync-token/><D:sync-level>1</D:sync-level><D:limit><D:nresults>1</D:nresults></D:limit><D:prop><D:getetag/></D:prop></D:sync-collection>`
)

func calendarMultigetGetetag(hrefs ...string) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop>`)
	for _, href := range hrefs {
		b.WriteString("<D:href>" + href + "</D:href>")
	}
	b.WriteString(`</C:calendar-multiget>`)
	return b.String()
}

// RFC 4918 §8.3 (SHOULD) and RFC 4791 §7.9: the responses to a request name
// the collection as the Request-URI spells it, so a client addressing a
// calendar by its slug finds the collection's own response at the URL it asked
// for and every member beneath it, and a multiget answers each href as sent. A
// numeric Request-URI is answered exactly as before.
func TestResponsesFollowTheRequestURISpellingOfTheCollection(t *testing.T) {
	for _, test := range []struct {
		name, method, target, depth, body string
		want                              []string
	}{
		{name: "PROPFIND by slug", method: "PROPFIND", target: "/dav/calendars/work/", depth: "1", body: getetagPropfind,
			want: []string{"/dav/calendars/work/", "/dav/calendars/work/a.ics", "/dav/calendars/work/b.ics"}},
		{name: "PROPFIND by id", method: "PROPFIND", target: "/dav/calendars/1/", depth: "1", body: getetagPropfind,
			want: []string{"/dav/calendars/1/", "/dav/calendars/1/a.ics", "/dav/calendars/1/b.ics"}},
		{name: "PROPFIND of a named address book", method: "PROPFIND", target: "/dav/addressbooks/My%20Book/", depth: "1", body: getetagPropfind,
			want: []string{"/dav/addressbooks/My%20Book/", "/dav/addressbooks/My%20Book/d.vcf"}},
		{name: "calendar-query by slug", method: "REPORT", target: "/dav/calendars/work/", depth: "1", body: calendarQueryGetetag,
			want: []string{"/dav/calendars/work/a.ics", "/dav/calendars/work/b.ics"}},
		{name: "calendar-multiget echoes each href", method: "REPORT", target: "/dav/calendars/work/", depth: "1",
			body: calendarMultigetGetetag("/dav/calendars/work/a", "/dav/calendars/1/b.ics", "/dav/calendars/work/a.ICS"),
			want: []string{"/dav/calendars/work/a", "/dav/calendars/1/b.ics", "/dav/calendars/work/a.ICS"}},
		{name: "addressbook-query of a named address book", method: "REPORT", target: "/dav/addressbooks/My%20Book/", depth: "1", body: addressbookQuery(getetagProp, anyFNFilter),
			want: []string{"/dav/addressbooks/My%20Book/d.vcf"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			h, user := spellingServer(t)
			handler := h.Propfind
			if test.method == "REPORT" {
				handler = h.Report
			}
			rr := serveDirectAs(handler, user, test.method, test.target, test.depth, test.body)
			assertStrictMultistatus(t, rr.Body.Bytes(), nil)
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, test.want...)
			for _, href := range test.want {
				if strings.HasSuffix(href, "/") {
					continue
				}
				ms.responseForHref(t, href).assertPropstatNames(t, http.StatusOK, davQN("getetag"))
			}
		})
	}
}

// RFC 6578 §3.6: a truncated sync-collection marks the Request-URI with 507, and
// reports the members under it, for a collection reached by its slug or name
// as for one reached by its id.
func TestSyncTruncationMarksTheRequestURI(t *testing.T) {
	for _, test := range []struct{ target, member string }{
		{target: "/dav/calendars/work/", member: "/dav/calendars/work/"},
		{target: "/dav/calendars/1/", member: "/dav/calendars/1/"},
		{target: "/dav/addressbooks/My%20Book/", member: "/dav/addressbooks/My%20Book/"},
	} {
		t.Run(test.target, func(t *testing.T) {
			h, user := spellingServer(t)
			if rr := putMember(h, user, "/dav/addressbooks/6/e.vcf", "e"); rr.Code != http.StatusCreated {
				t.Fatalf("PUT e.vcf = %d", rr.Code)
			}
			rr := serveDirectAs(h.Report, user, "REPORT", test.target, "0", syncOneResult)
			assertStrictMultistatus(t, rr.Body.Bytes(), nil)
			ms := decodeMultistatus(t, rr)
			hrefs := ms.hrefs()
			if !slices.Contains(hrefs, canonicalHref(test.target)) {
				t.Fatalf("truncated sync of %s names %v, want the Request-URI marked", test.target, hrefs)
			}
			ms.responseForHref(t, test.target).assertResponseStatus(t, http.StatusInsufficientStorage)
			for _, href := range hrefs {
				if !strings.HasPrefix(href, test.member) {
					t.Errorf("sync of %s reports %s outside the Request-URI", test.target, href)
				}
			}
		})
	}
}

// RFC 4918 §9.2.1, §8.3 and §14.7: PROPPATCH names its resource by the href a
// PROPFIND of the same Request-URI gives it, percent-encoded, with a literal
// "%" kept literal, and a collection's href keeps its trailing slash.
func TestProppatchNamesTheResourceAsPropfindDoes(t *testing.T) {
	const set = `<?xml version="1.0" encoding="utf-8"?><d:propertyupdate xmlns:d="DAV:" xmlns:x="urn:x"><d:set><d:prop><x:tag>v</x:tag></d:prop></d:set></d:propertyupdate>`
	for _, test := range []struct{ create, target, want string }{
		{create: "/dav/calendars/1/team%20standup.ics", target: "/dav/calendars/1/team%20standup.ics", want: "/dav/calendars/1/team%20standup.ics"},
		{create: "/dav/calendars/1/a%2541.ics", target: "/dav/calendars/1/a%2541.ics", want: "/dav/calendars/1/a%2541.ics"},
		{target: "/dav/calendars/1", want: "/dav/calendars/1/"},
		{target: "/dav/addressbooks/My%20Book/", want: "/dav/addressbooks/My%20Book/"},
	} {
		t.Run(test.target, func(t *testing.T) {
			h, user := spellingServer(t)
			h.store.DeadProperties = &fakeDeadPropertyRepo{}
			if test.create != "" {
				if rr := putMember(h, user, test.create, "uid-x"); rr.Code != http.StatusCreated {
					t.Fatalf("PUT %s = %d: %s", test.create, rr.Code, rr.Body.String())
				}
			}
			patch := serveDirectAs(h.Proppatch, user, "PROPPATCH", test.target, "", set)
			assertStrictMultistatus(t, patch.Body.Bytes(), []xml.Name{qn("urn:x", "tag")})
			decodeMultistatus(t, patch).assertHrefs(t, test.want)
			find := serveDirectAs(h.Propfind, user, "PROPFIND", test.target, "0", getetagPropfind)
			if got := decodeMultistatus(t, find).Responses[0].Hrefs[0]; got != test.want {
				t.Errorf("PROPFIND names %s as %q, PROPPATCH as %q", test.target, got, test.want)
			}
		})
	}
}

// RFC 4918 §5.2: a collection reached without its trailing slash is served as
// the collection, under the slash form, which Content-Location names.
func TestCollectionWithoutTrailingSlashCarriesContentLocation(t *testing.T) {
	for _, test := range []struct{ method, target, body, want string }{
		{method: "PROPFIND", target: "/dav/calendars/1", body: getetagPropfind, want: "/dav/calendars/1/"},
		{method: "PROPFIND", target: "/dav/calendars/work", body: getetagPropfind, want: "/dav/calendars/work/"},
		{method: "PROPFIND", target: "/dav/addressbooks/My%20Book", body: getetagPropfind, want: "/dav/addressbooks/My%20Book/"},
		{method: "PROPFIND", target: "/dav/calendars", body: getetagPropfind, want: "/dav/calendars/"},
		{method: "PROPFIND", target: "/dav/calendars/1/", body: getetagPropfind},
		{method: "PROPFIND", target: "/dav/calendars/1/a.ics", body: getetagPropfind},
	} {
		t.Run(test.target, func(t *testing.T) {
			h, user := spellingServer(t)
			rr := serveDirectAs(h.Propfind, user, test.method, test.target, "0", test.body)
			if got := rr.Header().Get("Content-Location"); got != test.want {
				t.Errorf("%s %s Content-Location = %q, want %q", test.method, test.target, got, test.want)
			}
			if test.want != "" {
				decodeMultistatus(t, rr).assertHrefs(t, test.want)
			}
		})
	}
}

// RFC 3986 §6 makes a.ics/ another URI than a.ics, and RFC 3986 §2.2 makes
// a%2Fb.ics one segment, not two. Neither names a resource this server can
// hold, so neither reaches the object a.ics or the member b.ics of a.
func TestRequestURIsNoResourceCanHaveAreRefused(t *testing.T) {
	for _, test := range []struct {
		method, target string
		want           int
	}{
		{method: http.MethodGet, target: "/dav/calendars/1/a.ics/", want: http.StatusNotFound},
		{method: "PROPFIND", target: "/dav/calendars/1/a.ics/", want: http.StatusNotFound},
		{method: http.MethodDelete, target: "/dav/calendars/1/a.ics/", want: http.StatusNotFound},
		{method: http.MethodDelete, target: "/dav/addressbooks/5/c.vcf/", want: http.StatusNotFound},
		{method: http.MethodGet, target: "/dav/calendars/1%2Fa.ics", want: http.StatusNotFound},
		{method: http.MethodDelete, target: "/dav/calendars/1%2Fa.ics", want: http.StatusNotFound},
		{method: http.MethodPut, target: "/dav/calendars/1%2Fnew.ics", want: http.StatusForbidden},
		{method: http.MethodPut, target: "/dav/calendars/1/x%2Fnew.ics", want: http.StatusForbidden},
	} {
		t.Run(test.method+" "+test.target, func(t *testing.T) {
			h, user := spellingServer(t)
			var body string
			if test.method == http.MethodPut {
				body = buildCalendarObject(buildVEvent("new"))
			}
			req := newDAVRequest(test.method, test.target, strings.NewReader(body), map[string]string{"Content-Type": "text/calendar", "Depth": "0"})
			if rr := serveDirect(h.ServeHTTP, user, req); rr.Code != test.want {
				t.Errorf("%s %s = %d, want %d: %s", test.method, test.target, rr.Code, test.want, rr.Body.String())
			}
			listed := listedHrefs(t, h, user, "/dav/calendars/1/")
			slices.Sort(listed)
			if !slices.Equal(listed, []string{"/dav/calendars/1/", "/dav/calendars/1/a.ics", "/dav/calendars/1/b.ics"}) {
				t.Errorf("after %s %s calendar 1 lists %v", test.method, test.target, listed)
			}
		})
	}
}

// A member stored under a name holding "/" (an earlier release could store
// one, and the resource_name backfill copied UIDs holding one) stays listed,
// under an href that writes the slash %2F, and is read at that href by GET,
// PROPFIND and multiget. RFC 3986 §2.2 keeps %2F apart from "/", so the same
// path with literal slashes names nothing. Writes through such a URL are
// refused: a new name holding "/" cannot be created (store.ValidMemberName),
// and the handlers that change a member find its collection from the decoded
// path, which puts it one level too deep.
func TestMembersStoredUnderASlashNameStayListedAndReadable(t *testing.T) {
	const href = "/dav/calendars/1/team%2Fstandup.ics"
	h, user := spellingServer(t)
	events := h.store.Events.(*fakeEventRepo)
	events.events["1:team-standup"] = &store.Event{ID: 99, CalendarID: 1, UID: "team-standup", ResourceName: "team/standup", RawICAL: buildCalendarObject(buildVEvent("team-standup")), ETag: "e"}

	if listed := listedHrefs(t, h, user, "/dav/calendars/1/"); !slices.Contains(listed, href) {
		t.Errorf("listing %v does not name %s", listed, href)
	}
	query := serveDirectAs(h.Report, user, "REPORT", "/dav/calendars/1/", "1", calendarQueryGetetag)
	decodeMultistatus(t, query).responseForHref(t, href).assertPropstatNames(t, http.StatusOK, davQN("getetag"))
	multiget := serveDirectAs(h.Report, user, "REPORT", "/dav/calendars/1/", "1", calendarMultigetGetetag(href))
	decodeMultistatus(t, multiget).responseForHref(t, href).assertPropstatNames(t, http.StatusOK, davQN("getetag"))
	propfind := serveDirectAs(h.Propfind, user, "PROPFIND", href, "0", getetagPropfind)
	decodeMultistatus(t, propfind).responseForHref(t, href).assertPropstatNames(t, http.StatusOK, davQN("getetag"))
	for _, test := range []struct {
		method, target string
		want           int
	}{
		{method: http.MethodGet, target: href, want: http.StatusOK},
		{method: http.MethodGet, target: "/dav/calendars/1/team/standup.ics", want: http.StatusNotFound},
		{method: http.MethodPut, target: "/dav/calendars/1/new%2Fname.ics", want: http.StatusForbidden},
		{method: http.MethodDelete, target: href, want: http.StatusForbidden},
	} {
		var body io.Reader
		if test.method == http.MethodPut {
			body = strings.NewReader(buildCalendarObject(buildVEvent("new")))
		}
		req := newDAVRequest(test.method, test.target, body, map[string]string{"Content-Type": "text/calendar"})
		if rr := serveDirect(h.ServeHTTP, user, req); rr.Code != test.want {
			t.Errorf("%s %s = %d, want %d: %s", test.method, test.target, rr.Code, test.want, rr.Body.String())
		}
	}
	if _, ok := events.events["1:new"]; ok {
		t.Error("PUT new%2Fname.ics stored a member")
	}
}

// RFC 9110 §10.2.2: Location is a URI reference, so the 201 of a COPY or MOVE
// percent-encodes the destination it names.
func TestCopyMoveLocationIsPercentEncoded(t *testing.T) {
	for _, test := range []struct{ method, source, destination string }{
		{method: "COPY", source: "/dav/calendars/1/a.ics", destination: "/dav/calendars/2/caf%C3%A9%20x.ics"},
		{method: "MOVE", source: "/dav/calendars/1/a.ics", destination: "/dav/calendars/2/caf%C3%A9%20x.ics"},
		{method: "COPY", source: "/dav/addressbooks/5/c.vcf", destination: "/dav/addressbooks/6/caf%C3%A9%20x.vcf"},
		{method: "MOVE", source: "/dav/addressbooks/5/c.vcf", destination: "/dav/addressbooks/6/caf%C3%A9%20x.vcf"},
	} {
		t.Run(test.method+" "+test.source, func(t *testing.T) {
			h, user := spellingServer(t)
			rr := serveCopyMove(h, newCopyMoveRequest(test.method, test.source, test.destination, user))
			if rr.Code != http.StatusCreated {
				t.Fatalf("%s = %d: %s", test.method, rr.Code, rr.Body.String())
			}
			if got := rr.Header().Get("Location"); got != test.destination {
				t.Errorf("%s Location = %q, want %q", test.method, got, test.destination)
			}
		})
	}
}

// RFC 3986 §6.2.2.2: a percent-encoded unreserved character is the character
// itself, so %61.ics is a.ics and is answered under the normal spelling, and a
// Destination's %7E is "~".
func TestPercentEncodedUnreservedCharactersNameTheSameResource(t *testing.T) {
	h, user := spellingServer(t)
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/calendars/1/%61.ics", "", ""); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "UID:a") {
		t.Errorf("GET %%61.ics = %d, want a.ics: %s", rr.Code, rr.Body.String())
	}
	decodeMultistatus(t, serveDirectAs(h.Propfind, user, "PROPFIND", "/dav/calendars/1/%61.ics", "0", getetagPropfind)).assertHrefs(t, "/dav/calendars/1/a.ics")
	move := serveCopyMove(h, newCopyMoveRequest("MOVE", "/dav/calendars/1/a.ics", "/dav/calendars/2/%7Ea.ics", user))
	if move.Code != http.StatusCreated || move.Header().Get("Location") != "/dav/calendars/2/~a.ics" {
		t.Fatalf("MOVE to %%7Ea.ics = %d with Location %q", move.Code, move.Header().Get("Location"))
	}
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/calendars/2/~a.ics", "", ""); rr.Code != http.StatusOK {
		t.Errorf("GET ~a.ics after MOVE to %%7Ea.ics = %d, want 200", rr.Code)
	}
}
