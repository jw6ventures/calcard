package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A row stored by an earlier release under its URL's last extension stripped
// still answers at that URL (resolveMemberName): meeting answers at
// meeting.2026. Which stored name the URL resolves to depends only on which
// rows exist, so a getetag-only multiget naming the member by that URL reads
// no object body, as it reads none for the member's own href.
func TestLegacyAliasHrefInGetetagMultigetReadsNoBody(t *testing.T) {
	h, user := memberIdentityServer()
	events := h.store.Events.(*fakeEventRepo)
	contacts := h.store.Contacts.(*fakeContactRepo)
	events.events["1:meeting"] = &store.Event{ID: 1, CalendarID: 1, UID: "meeting", ResourceName: "meeting", RawICAL: buildCalendarObject(buildVEvent("meeting")), ETag: "meeting-etag"}
	contacts.contacts["5:alice"] = &store.Contact{ID: 1, AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "alice-etag"}

	for _, tc := range []struct {
		collection, report, href, etag string
		bodyReads                      func() (single, batched int)
	}{
		{"/dav/calendars/1/", "calendar-multiget", "/dav/calendars/1/meeting.2026", "meeting-etag", func() (int, int) {
			return events.resourceLookupCount, len(events.bodyBatchBytes)
		}},
		{"/dav/addressbooks/5/", "addressbook-multiget", "/dav/addressbooks/5/alice.card", "alice-etag", func() (int, int) {
			return contacts.resourceLookupCount, len(contacts.bodyBatchBytes)
		}},
	} {
		rr := serveDirectAs(h.ServeHTTP, user, "REPORT", tc.collection, "0", singleHrefMultiget(tc.report, tc.href))
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("%s of %s = %d, want 207: %s", tc.report, tc.href, rr.Code, rr.Body.String())
		}
		if got := memberStatusCode(t, rr, tc.href); !strings.Contains(got, "200") || !strings.Contains(rr.Body.String(), tc.etag) {
			t.Errorf("%s of %s = %q, want 200 with the stored row's ETag: %s", tc.report, tc.href, got, rr.Body.String())
		}
		if single, batched := tc.bodyReads(); single != 0 || batched != 0 {
			t.Errorf("%s of the alias %s read bodies: %d single, %d batched; want none", tc.report, tc.href, single, batched)
		}
	}
}
