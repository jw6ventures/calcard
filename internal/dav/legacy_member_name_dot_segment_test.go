package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// dotSegmentNames are names a release before store.ValidMemberName could
// store, holding a slash and an empty, "." or ".." part: cleaned, each is the
// path of another member ("event" or "team/event").
var dotSegmentNames = []string{"team/../event", "team/./event", "team//event", "/event"}

// A legacy member whose name holds a slash and an empty, "." or ".." part has
// no path of its own: the decoded path its escaped href names cleans to
// another member's (RFC 3986 §5.2.4), so every privilege on it would be
// decided by that member's ACL. It is advertised by no listing and answers 404
// to every method at its escaped href, while a legacy name such as team/alice,
// which cleaning leaves alone, stays listed and readable.
func TestLegacyDotSegmentMembersAreNeitherServedNorListed(t *testing.T) {
	h, user := memberIdentityServer()
	events := h.store.Events.(*fakeEventRepo).events
	contacts := h.store.Contacts.(*fakeContactRepo).contacts
	events["1:event"] = &store.Event{ID: 1, CalendarID: 1, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "e"}
	events["1:team-alice"] = &store.Event{ID: 2, CalendarID: 1, UID: "team-alice", ResourceName: "team/alice", RawICAL: buildCalendarObject(buildVEvent("team-alice")), ETag: "a"}
	contacts["5:event"] = &store.Contact{ID: 1, AddressBookID: 5, UID: "event", ResourceName: "event", RawVCard: buildVCard("3.0", "UID:event", "FN:Event"), ETag: "e"}
	contacts["5:team-alice"] = &store.Contact{ID: 2, AddressBookID: 5, UID: "team-alice", ResourceName: "team/alice", RawVCard: buildVCard("3.0", "UID:team-alice", "FN:Alice"), ETag: "a"}
	for i, name := range dotSegmentNames {
		uid := "dot-" + string(rune('a'+i))
		events["1:"+uid] = &store.Event{ID: int64(10 + i), CalendarID: 1, UID: uid, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: "d"}
		contacts["5:"+uid] = &store.Contact{ID: int64(10 + i), AddressBookID: 5, UID: uid, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+uid, "FN:Dot"), ETag: "d"}
	}

	for _, domain := range []struct {
		collection, report string
		href               func(collectionHref, name string) string
	}{
		{collection: "/dav/calendars/1/", report: "calendar-multiget", href: calendarObjectHref},
		{collection: "/dav/addressbooks/5/", report: "addressbook-multiget", href: addressObjectHref},
	} {
		listed := listedHrefs(t, h, user, domain.collection)
		readable := domain.href(domain.collection, "team/alice")
		if !slices.Contains(listed, readable) {
			t.Errorf("listing of %s %v does not name %s", domain.collection, listed, readable)
		}
		if rr := serveDirectAs(h.ServeHTTP, user, http.MethodGet, readable, "", ""); rr.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200: %s", readable, rr.Code, rr.Body.String())
		}
		for _, name := range dotSegmentNames {
			href := domain.href(domain.collection, name)
			if slices.Contains(listed, href) {
				t.Errorf("listing of %s advertises %s, which cannot be fetched", domain.collection, href)
			}
			// MKCOL and MKCALENDAR answer their own preconditions elsewhere,
			// but not here: the cleaned path is a sibling's, not the one named.
			for _, method := range []string{http.MethodGet, http.MethodHead, "PROPFIND", http.MethodPut, http.MethodDelete, "MKCOL", "MKCALENDAR"} {
				var rr *httptest.ResponseRecorder
				switch method {
				case "PROPFIND":
					rr = serveDirectAs(h.ServeHTTP, user, method, href, "0", getetagPropfind)
				case http.MethodPut:
					rr = putMember(h, user, href, "dot")
				default:
					rr = serveDirectAs(h.ServeHTTP, user, method, href, "", "")
				}
				if rr.Code != http.StatusNotFound {
					t.Errorf("%s %s = %d, want 404: %s", method, href, rr.Code, rr.Body.String())
				}
			}
			multiget := serveDirectAs(h.ServeHTTP, user, "REPORT", domain.collection, "0", singleHrefMultiget(domain.report, href))
			if got := memberStatusCode(t, multiget, href); !strings.Contains(got, "404") {
				t.Errorf("multiget of %s = %q, want 404", href, got)
			}
		}
	}
	query := serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "1", calendarQueryGetetag)
	queried := decodeMultistatus(t, query).hrefs()
	if !slices.Contains(queried, calendarObjectHref("/dav/calendars/1/", "team/alice")) {
		t.Errorf("calendar-query %v does not name team%%2Falice.ics", queried)
	}
	for _, name := range dotSegmentNames {
		if href := calendarObjectHref("/dav/calendars/1/", name); slices.Contains(queried, href) {
			t.Errorf("calendar-query advertises %s", href)
		}
	}
	if _, ok := events["1:dot"]; ok {
		t.Error("PUT at a dot-segment href stored an event")
	}
	if _, ok := contacts["5:dot"]; ok {
		t.Error("PUT at a dot-segment href stored a contact")
	}
}

// RFC 3744 §5.5 decides a privilege on a resource by that resource's own ACL.
// A legacy member stored under a slash name is decided at its canonical path,
// built from its collection and stored name, so a deny on team/alice refuses
// it while its sibling team/bob, which only the collection's grant covers,
// stays readable. A member whose name cleans to a sibling's, team/../event,
// is never decided by that sibling's grant: it is not read at all.
func TestLegacySlashMemberReadIsDecidedByItsOwnACL(t *testing.T) {
	delegate := &store.User{ID: 2}
	h := objectWriteServer(&fakeLockRepo{}, []store.ACLEntry{
		delegateACE("/dav/calendars/5", "read", true),
		delegateACE("/dav/addressbooks/6", "read", true),
		delegateACE("/dav/calendars/5/team/alice", "read", false),
		delegateACE("/dav/addressbooks/6/team/alice", "read", false),
		delegateACE("/dav/calendars/5/event", "read", true),
		delegateACE("/dav/addressbooks/6/event", "read", true),
		delegateACE(store.MemberStatePath("/dav/calendars/5", "team/../event"), "read", false),
		delegateACE(store.MemberStatePath("/dav/addressbooks/6", "team/../event"), "read", false),
	})
	events := h.store.Events.(*fakeEventRepo).events
	contacts := h.store.Contacts.(*fakeContactRepo).contacts
	for i, name := range []string{"team/alice", "team/bob", "team/../event"} {
		uid := "legacy-" + string(rune('a'+i))
		events["5:"+uid] = &store.Event{ID: int64(20 + i), CalendarID: 5, UID: uid, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: uid}
		contacts["6:"+uid] = &store.Contact{ID: int64(20 + i), AddressBookID: 6, UID: uid, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+uid, "FN:"+uid), ETag: uid}
	}
	for _, domain := range []struct {
		collection string
		href       func(collectionHref, name string) string
	}{
		{collection: "/dav/calendars/5", href: calendarObjectHref},
		{collection: "/dav/addressbooks/6", href: addressObjectHref},
	} {
		for _, tc := range []struct {
			name string
			want int
			uid  string
		}{
			{name: "team/alice", want: http.StatusNotFound},
			{name: "team/bob", want: http.StatusOK, uid: "legacy-b"},
			{name: "event", want: http.StatusOK, uid: "event"},
			{name: "team/../event", want: http.StatusNotFound},
		} {
			href := domain.href(domain.collection, tc.name)
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				rr := serveDirectAs(h.ServeHTTP, delegate, method, href, "", "")
				if rr.Code != tc.want {
					t.Errorf("%s %s as the delegate = %d, want %d: %s", method, href, rr.Code, tc.want, rr.Body.String())
				}
				if method == http.MethodGet && tc.uid != "" && !strings.Contains(rr.Body.String(), "UID:"+tc.uid) {
					t.Errorf("GET %s served another member: %s", href, rr.Body.String())
				}
			}
		}
	}
}

// RFC 9110 §15.5.6 answers a method the target does not serve with 405 and
// the Allow it does serve, which the path alone decides. A collection named by
// slug or name whose lookup fails therefore does not turn that 405 into the
// server's failure.
func TestUnservedMethodOnSlugMemberIsRefusedBeforeTheCollectionLookup(t *testing.T) {
	for _, tc := range []struct {
		target                   string
		calendarFails, bookFails int
	}{
		{target: "/dav/calendars/work/x.ics", calendarFails: -1},
		{target: "/dav/addressbooks/Contacts/x.vcf", bookFails: -1},
	} {
		h, user := lookupFailureServer(tc.calendarFails, tc.bookFails)
		rr := serveDirectAs(h.ServeHTTP, user, http.MethodPost, tc.target, "", "")
		if rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s with a failing collection lookup = %d, want 405: %s", tc.target, rr.Code, rr.Body.String())
		}
		if allow := rr.Header().Get("Allow"); !strings.Contains(allow, "GET") || strings.Contains(allow, "POST") {
			t.Errorf("POST %s Allow = %q, want the member's methods", tc.target, allow)
		}
	}
}
