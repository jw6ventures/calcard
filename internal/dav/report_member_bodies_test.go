package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// vanishingEventRepo and vanishingContactRepo delete every member a body
// read addresses just before reading it: a body read that no longer finds
// rows the request's metadata read listed, which a store read snapshot never
// gives and so can only mean the snapshot did not hold.
type vanishingEventRepo struct{ *fakeEventRepo }

func (r vanishingEventRepo) ReadBodies(ctx context.Context, calendarID int64, ids []int64, maxBytes int) (store.MemberBodies[store.Event], error) {
	deleteListed(r.events, ids, func(ev store.Event) int64 { return ev.ID })
	return r.fakeEventRepo.ReadBodies(ctx, calendarID, ids, maxBytes)
}

type vanishingContactRepo struct{ *fakeContactRepo }

func (r vanishingContactRepo) ReadBodies(ctx context.Context, bookID int64, ids []int64, maxBytes int) (store.MemberBodies[store.Contact], error) {
	deleteListed(r.contacts, ids, func(c store.Contact) int64 { return c.ID })
	return r.fakeContactRepo.ReadBodies(ctx, bookID, ids, maxBytes)
}

// deleteListed deletes the rows whose ids are listed.
func deleteListed[T any](rows map[string]*T, ids []int64, id func(T) int64) {
	listed := make(map[int64]bool, len(ids))
	for _, i := range ids {
		listed[i] = true
	}
	for key, row := range rows {
		if listed[id(*row)] {
			delete(rows, key)
		}
	}
}

// A member the metadata read listed and the body read cannot find is a
// failure of the request, never a silent omission: a sync-collection page
// leaving it out would carry a token past a change the client never saw
// (RFC 6578 §3.4, §3.6), and a query or multiget would answer an incomplete
// set as complete.
func TestReportFailsWhenABodyReadMissesAListedMember(t *testing.T) {
	stamp := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	owner := &store.User{ID: 1}
	for _, tc := range []struct{ name, target, depth, body string }{
		{name: "calendar-query", target: "/dav/calendars/5/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>
</C:calendar-query>`},
		{name: "calendar-multiget", target: "/dav/calendars/5/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <D:href>/dav/calendars/5/a.ics</D:href>
</C:calendar-multiget>`},
		{name: "calendar sync-collection", target: "/dav/calendars/5/", body: initialSyncBody(`<D:getetag/><C:calendar-data/>`, "")},
		{name: "addressbook-query", target: "/dav/addressbooks/6/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <card:filter/>
</card:addressbook-query>`},
		{name: "addressbook-multiget", target: "/dav/addressbooks/6/", depth: "0", body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <D:href>/dav/addressbooks/6/a.vcf</D:href>
</card:addressbook-multiget>`},
		{name: "address book sync-collection", target: "/dav/addressbooks/6/", body: initialSyncBody(`<D:getetag/><card:address-data/>`, "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewDavServer(Options{Store: &store.Store{
				Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: {ID: 5, UserID: 1, Name: "Owner", UpdatedAt: stamp, CTag: 1}}},
				Events: vanishingEventRepo{&fakeEventRepo{tombstones: &fakeDeletedResourceRepo{}, events: map[string]*store.Event{
					"5:a": {ID: 1, CalendarID: 5, UID: "a", ResourceName: "a", ETag: "a-etag", LastModified: stamp,
						RawICAL: buildCalendarObject(buildVEvent("a", "SUMMARY:Readable"))},
				}}},
				AddressBooks: &fakeAddressBookRepo{books: map[int64]*store.AddressBook{6: {ID: 6, UserID: 1, Name: "Owner", UpdatedAt: stamp, CTag: 1}}},
				Contacts: vanishingContactRepo{&fakeContactRepo{tombstones: &fakeDeletedResourceRepo{}, contacts: map[string]*store.Contact{
					"6:a": {ID: 1, AddressBookID: 6, UID: "a", ResourceName: "a", ETag: "a-etag", LastModified: stamp,
						RawVCard: buildVCard("3.0", "UID:a", "FN:Readable")},
				}}},
				ACLEntries:       &fakeACLRepo{},
				DeletedResources: &fakeDeletedResourceRepo{},
				Locks:            &fakeLockRepo{},
			}})
			rr := serveDirectAs(h.ServeHTTP, owner, "REPORT", tc.target, tc.depth, tc.body)
			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500 for a member the body read missed: %s", rr.Code, rr.Body.String())
			}
			if body := rr.Body.String(); strings.Contains(body, "sync-token") || strings.Contains(body, "a-etag") {
				t.Fatalf("the failed report still carries a token or member:\n%s", body)
			}
		})
	}
}

// unaddressableSyncFixture is user 1's calendar 1 and address book 5, each
// holding an ordinary member, a stored member whose name has no path of its
// own (team/../x), and the tombstone of another such member.
func unaddressableSyncFixture() *DavServer {
	calendarTombstones := &fakeDeletedResourceRepo{deleted: []store.DeletedResource{
		{ID: 1, ResourceType: "event", CollectionID: 1, UID: "gone", ResourceName: "a/../b", DeletedAt: limitsFixtureModified},
	}}
	bookTombstones := &fakeDeletedResourceRepo{deleted: []store.DeletedResource{
		{ID: 2, ResourceType: "contact", CollectionID: 5, UID: "gone", ResourceName: "a/../b", DeletedAt: limitsFixtureModified},
	}}
	return NewDavServer(Options{Store: &store.Store{
		Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: limitsFixtureModified}, Editor: true},
		}},
		Events: &fakeEventRepo{tombstones: calendarTombstones, events: map[string]*store.Event{
			"1:ok":     {ID: 1, CalendarID: 1, UID: "ok", ResourceName: "ok", ETag: "ok-etag", LastModified: limitsFixtureModified, RawICAL: buildCalendarObject(buildVEvent("ok"))},
			"1:legacy": {ID: 2, CalendarID: 1, UID: "legacy", ResourceName: "team/../x", ETag: "legacy-etag", LastModified: limitsFixtureModified, RawICAL: buildCalendarObject(buildVEvent("legacy"))},
		}},
		AddressBooks: &fakeAddressBookRepo{books: map[int64]*store.AddressBook{5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: limitsFixtureModified}}},
		Contacts: &fakeContactRepo{tombstones: bookTombstones, contacts: map[string]*store.Contact{
			"5:ok":     {ID: 1, AddressBookID: 5, UID: "ok", ResourceName: "ok", ETag: "ok-etag", LastModified: limitsFixtureModified, RawVCard: buildVCard("3.0", "UID:ok", "FN:Ok")},
			"5:legacy": {ID: 2, AddressBookID: 5, UID: "legacy", ResourceName: "team/../x", ETag: "legacy-etag", LastModified: limitsFixtureModified, RawVCard: buildVCard("3.0", "UID:legacy", "FN:Legacy")},
		}},
		DeletedResources: &fakeDeletedResourceRepo{},
	}})
}

// A stored member whose name has no path of its own is served at no href, to
// its owner or anyone else, so a sync-collection since a token neither lists
// it nor reports it -- or the tombstone of one -- removed, and does not refuse
// the token for it: the page answers the members it can name, and its token
// moves past the rest.
func TestSyncCollectionPassesOverUnaddressableMembers(t *testing.T) {
	owner := &store.User{ID: 1}
	for _, tc := range []struct {
		name, target, kind string
		id                 int64
		ok                 string
	}{
		{name: "calendar", target: "/dav/calendars/1/", kind: "cal", id: 1, ok: "/dav/calendars/1/ok.ics"},
		{name: "address book", target: "/dav/addressbooks/5/", kind: "card", id: 5, ok: "/dav/addressbooks/5/ok.vcf"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := unaddressableSyncFixture()
			since := buildSyncToken(tc.kind, tc.id, limitsFixtureModified.Add(-time.Hour))

			rr := serveDirectAs(h.ServeHTTP, owner, "REPORT", tc.target, "", syncCollectionBody(since))

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("status = %d, want 207 with the token accepted: %s", rr.Code, rr.Body.String())
			}
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, tc.target, tc.ok)
			if body := rr.Body.String(); strings.Contains(body, "legacy") || strings.Contains(body, "%2F") {
				t.Fatalf("the page names an unaddressable member or tombstone:\n%s", body)
			}
		})
	}
}
