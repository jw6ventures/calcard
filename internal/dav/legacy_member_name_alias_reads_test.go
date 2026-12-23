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
		rr := serveDirectAs(h, user, "REPORT", tc.collection, "0", singleHrefMultiget(tc.report, tc.href))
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

// One multiget mixing every way an href can name a member resolves each href
// by itself, though their names are read together: a member stored under the
// full name wins over the legacy alias its URL also spells, an alias reaches
// the legacy member however many hrefs share it, and a legacy name with no
// path of its own answers for nothing. All names cost one read, and the
// members they resolve to one more.
func TestMultigetResolvesMixedMemberNamesInOneRead(t *testing.T) {
	h, user := memberIdentityServer()
	events := h.store.Events.(*fakeEventRepo)
	contacts := h.store.Contacts.(*fakeContactRepo)
	for i, name := range []string{"meeting", "review", "review.txt", "a/."} {
		id := int64(i + 1)
		events.events["1:"+name] = &store.Event{ID: id, CalendarID: 1, UID: name, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(name)), ETag: "etag-" + name}
		contacts.contacts["5:"+name] = &store.Contact{ID: id, AddressBookID: 5, UID: name, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+name, "FN:"+name), ETag: "etag-" + name}
	}

	for _, tc := range []struct {
		collection, report, depth, extension string
		metadataReads                        *int
	}{
		{"/dav/calendars/1/", "calendar-multiget", "1", ".ics", &events.metadataLookupCount},
		{"/dav/addressbooks/5/", "addressbook-multiget", "0", ".vcf", &contacts.metadataLookupCount},
	} {
		t.Run(tc.report, func(t *testing.T) {
			members := []struct{ segment, etag string }{
				{"meeting" + tc.extension, "etag-meeting"},
				{"meeting", "etag-meeting"},
				{"meeting.2026", "etag-meeting"},
				{"meeting.txt", "etag-meeting"},
				{"meeting.2026", "etag-meeting"},
				{"review.txt", "etag-review.txt"},
				{"review.pdf", "etag-review"},
				{"review.txt.bak", "etag-review.txt"},
				{"gone.txt", ""},
				{"a%2F..b", ""},
			}
			hrefs := make([]string, len(members))
			for i, member := range members {
				hrefs[i] = tc.collection + member.segment
			}

			rr := serveDirectAs(h, user, "REPORT", tc.collection, tc.depth, singleHrefMultiget(tc.report, strings.Join(hrefs, "</D:href><D:href>")))

			responses := decodeMultistatus(t, rr).Responses
			if len(responses) != len(members) {
				t.Fatalf("responses = %d, want %d: %s", len(responses), len(members), rr.Body.String())
			}
			for i, member := range members {
				if member.etag == "" {
					if !strings.Contains(responses[i].Status, "404") {
						t.Errorf("%s = %q, want 404", hrefs[i], responses[i].Status)
					}
					continue
				}
				responses[i].assertPropValue(t, davQN("getetag"), http.StatusOK, `"`+member.etag+`"`)
			}
			if *tc.metadataReads != 2 {
				t.Errorf("metadata reads = %d, want one resolving the names and one of the members", *tc.metadataReads)
			}
		})
	}
}
