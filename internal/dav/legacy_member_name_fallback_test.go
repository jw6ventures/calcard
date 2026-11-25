package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// legacyNameServer is memberIdentityServer holding what a release that
// stripped every extension stored: the contact PUT at alice@example.com as
// alice@example, and the event PUT at x.txt as x.
func legacyNameServer() (*DavServer, *store.User) {
	h, user := memberIdentityServer()
	h.store.Contacts.(*fakeContactRepo).contacts["5:legacy-alice"] = &store.Contact{ID: 7, AddressBookID: 5, UID: "legacy-alice", ResourceName: "alice@example", RawVCard: buildVCard("3.0", "UID:legacy-alice", "FN:Alice"), ETag: "alice-etag"}
	h.store.Events.(*fakeEventRepo).events["1:legacy-x"] = &store.Event{ID: 8, CalendarID: 1, UID: "legacy-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("legacy-x")), ETag: "x-etag"}
	return h, user
}

// A member stored under its legacy name answers at every URL it answered at
// when it was stored -- the client's own URL included -- for every method, so
// a client that kept that URL goes on reading, updating and deleting it.
func TestLegacyMembersAnswerAtTheURLTheyWereWrittenTo(t *testing.T) {
	for _, test := range []struct {
		name, target, uid string
		body              func(uid string) string
	}{
		{name: "contact", target: "/dav/addressbooks/5/alice@example.com", uid: "legacy-alice", body: func(uid string) string { return buildVCard("3.0", "UID:"+uid, "FN:Changed") }},
		{name: "event", target: "/dav/calendars/1/x.txt", uid: "legacy-x", body: func(uid string) string { return buildCalendarObject(buildVEvent(uid, "SUMMARY:changed")) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			h, user := legacyNameServer()
			if rr := serveDirectAs(h.Get, user, http.MethodGet, test.target, "", ""); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "UID:"+test.uid) {
				t.Errorf("GET %s = %d, want the stored %s: %s", test.target, rr.Code, test.uid, rr.Body.String())
			}
			propfind := serveDirectAs(h.Propfind, user, "PROPFIND", test.target, "0", getetagPropfind)
			decodeMultistatus(t, propfind).responseForHref(t, test.target).assertPropstatNames(t, http.StatusOK, davQN("getetag"))
			if rr := putMember(h, user, test.target, test.uid); rr.Code != http.StatusNoContent {
				t.Errorf("PUT %s with the stored UID = %d, want 204: %s", test.target, rr.Code, rr.Body.String())
			}
			if rr := serveDirectAs(h.Delete, user, http.MethodDelete, test.target, "", ""); rr.Code != http.StatusNoContent {
				t.Errorf("DELETE %s = %d, want 204: %s", test.target, rr.Code, rr.Body.String())
			}
			if rr := serveDirectAs(h.Get, user, http.MethodGet, test.target, "", ""); rr.Code != http.StatusNotFound {
				t.Errorf("GET %s after DELETE = %d, want 404", test.target, rr.Code)
			}
		})
	}
}

// A calendar-multiget naming a legacy member by the client's own URL is
// answered for it, under that href.
func TestLegacyMemberAnswersAMultigetAtTheClientsURL(t *testing.T) {
	h, user := legacyNameServer()
	rr := serveDirectAs(h.Report, user, "REPORT", "/dav/calendars/1/", "1", calendarMultigetGetetag("/dav/calendars/1/x.txt"))
	decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/x.txt").assertPropstatNames(t, http.StatusOK, davQN("getetag"))
}

// A name stored since names kept their dots never answers to another name:
// with no legacy member to fall back to, bob@example.com is created as itself
// and bob@example.org and bob@example.vcf name nothing; and when both a
// legacy member and a member stored under the full name exist, the full name
// is the one a URL reaches.
func TestNewMemberNamesDoNotFallBack(t *testing.T) {
	h, user := legacyNameServer()
	put := putMember(h, user, "/dav/addressbooks/5/bob@example.com", "bob")
	if put.Code != http.StatusCreated || put.Header().Get("Location") != "/dav/addressbooks/5/bob@example.com.vcf" {
		t.Fatalf("PUT bob@example.com = %d with Location %q", put.Code, put.Header().Get("Location"))
	}
	for _, target := range []string{"/dav/addressbooks/5/bob@example.org", "/dav/addressbooks/5/bob@example.vcf"} {
		if rr := serveDirectAs(h.Get, user, http.MethodGet, target, "", ""); rr.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404: %s", target, rr.Code, rr.Body.String())
		}
	}
	if rr := putMember(h, user, "/dav/addressbooks/5/alice@example.com.vcf", "new-alice"); rr.Code != http.StatusCreated {
		t.Fatalf("PUT alice@example.com.vcf beside the legacy alice@example = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/addressbooks/5/alice@example.com", "", ""); !strings.Contains(rr.Body.String(), "UID:new-alice") {
		t.Errorf("GET alice@example.com = %d %s, want the member stored under that full name", rr.Code, rr.Body.String())
	}
}
