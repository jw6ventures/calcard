package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// boundBodiesFixture is user 1's calendar 5 and address book 6, each holding
// a member "a" the delegate (user 2) may read and a member "d" the delegate
// is denied, with the delegate granted read on both collections.
type boundBodiesFixture struct {
	h        *DavServer
	events   *fakeEventRepo
	contacts *fakeContactRepo
	acl      *fakeACLRepo
}

func newBoundBodiesFixture() boundBodiesFixture {
	stamp := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	acl := &fakeACLRepo{entries: []store.ACLEntry{
		withACEID(1, delegateACE("/dav/calendars/5", "read", true)),
		withACEID(2, delegateACE("/dav/calendars/5/d", "read", false)),
		withACEID(3, delegateACE("/dav/addressbooks/6", "read", true)),
		withACEID(4, delegateACE("/dav/addressbooks/6/d", "read", false)),
	}}
	events := &fakeEventRepo{acl: acl, tombstones: &fakeDeletedResourceRepo{}, events: map[string]*store.Event{
		"5:a": {ID: 1, CalendarID: 5, UID: "a", ResourceName: "a", ETag: "a-etag", LastModified: stamp,
			RawICAL: buildCalendarObject(buildVEvent("a", "SUMMARY:Readable"))},
		"5:d": {ID: 2, CalendarID: 5, UID: "d", ResourceName: "d", ETag: "d-etag", LastModified: stamp.Add(time.Second),
			RawICAL: buildCalendarObject(buildVEvent("d", "SUMMARY:Secret"))},
	}}
	contacts := &fakeContactRepo{acl: acl, tombstones: &fakeDeletedResourceRepo{}, contacts: map[string]*store.Contact{
		"6:a": {ID: 1, AddressBookID: 6, UID: "a", ResourceName: "a", ETag: "a-etag", LastModified: stamp,
			RawVCard: buildVCard("3.0", "UID:a", "FN:Readable")},
		"6:d": {ID: 2, AddressBookID: 6, UID: "d", ResourceName: "d", ETag: "d-etag", LastModified: stamp.Add(time.Second),
			RawVCard: buildVCard("3.0", "UID:d", "FN:Secret")},
	}}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars:        &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: {ID: 5, UserID: 1, Name: "Owner", UpdatedAt: stamp, CTag: 1}}},
		Events:           events,
		AddressBooks:     &fakeAddressBookRepo{books: map[int64]*store.AddressBook{6: {ID: 6, UserID: 1, Name: "Owner", UpdatedAt: stamp, CTag: 1}}},
		Contacts:         contacts,
		ACLEntries:       acl,
		DeletedResources: &fakeDeletedResourceRepo{},
		Locks:            &fakeLockRepo{},
	}})
	return boundBodiesFixture{h: h, events: events, contacts: contacts, acl: acl}
}

func withACEID(id int64, entry store.ACLEntry) store.ACLEntry {
	entry.ID = id
	return entry
}

// moveDeniedOntoReadable is what an owner's MOVE of d onto a does to the
// stored state: a is gone, d's row holds the name a, and d's ACL entries
// travel with it.
func (f boundBodiesFixture) moveDeniedOntoReadable() {
	delete(f.events.events, "5:a")
	f.events.events["5:d"].ResourceName = "a"
	delete(f.contacts.contacts, "6:a")
	f.contacts.contacts["6:d"].ResourceName = "a"
	_ = f.acl.MoveResourcePath(context.Background(), "/dav/calendars/5/d", "/dav/calendars/5/a")
	_ = f.acl.MoveResourcePath(context.Background(), "/dav/addressbooks/6/d", "/dav/addressbooks/6/a")
}

// denyReadable adds an entry denying the delegate a, leaving every row as it
// was.
func (f boundBodiesFixture) denyReadable() {
	f.acl.entries = append(f.acl.entries,
		withACEID(5, delegateACE("/dav/calendars/5/a", "read", false)),
		withACEID(6, delegateACE("/dav/addressbooks/6/a", "read", false)))
}

var boundBodyReports = []struct {
	name, target, depth, body string
	// multigetHref is the href a multiget names a by, which it answers 404
	// once a is no longer readable.
	multigetHref string
}{
	{name: "calendar-query", target: "/dav/calendars/5/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`},
	{name: "calendar-query judged by its object", target: "/dav/calendars/5/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>
</C:calendar-query>`},
	{name: "calendar-multiget", target: "/dav/calendars/5/", depth: "1", multigetHref: "/dav/calendars/5/a.ics", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <D:href>/dav/calendars/5/a.ics</D:href>
</C:calendar-multiget>`},
	{name: "calendar sync-collection", target: "/dav/calendars/5/", depth: "", body: initialSyncBody(`<D:getetag/><C:calendar-data/>`, "")},
	{name: "addressbook-query", target: "/dav/addressbooks/6/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <card:filter/>
</card:addressbook-query>`},
	{name: "addressbook-query judged by its card", target: "/dav/addressbooks/6/", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <card:filter><card:prop-filter name="FN"/></card:filter>
</card:addressbook-query>`},
	{name: "addressbook-multiget", target: "/dav/addressbooks/6/", depth: "0", multigetHref: "/dav/addressbooks/6/a.vcf", body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <D:href>/dav/addressbooks/6/a.vcf</D:href>
</card:addressbook-multiget>`},
	{name: "address book sync-collection", target: "/dav/addressbooks/6/", depth: "", body: initialSyncBody(`<D:getetag/><card:address-data/>`, "")},
}

// A REPORT decides which members the requester may read from their metadata,
// and reads the bodies it sends afterwards. A body read by name alone would
// carry whatever the name holds by then: an owner's MOVE of a read-denied
// member onto a readable one between the two reads would send the denied
// member's data and entity tag under the readable one's authorization, and an
// entry denying the member added in between would go unheeded. Each body is
// read bound to the version and the ACL entries its decision saw, so the
// member is decided again and, denied now, left out -- or answered 404 by a
// multiget, which owes the href a response.
func TestReportBodiesAreReadUnderTheDecisionThatAuthorizedThem(t *testing.T) {
	delegate := &store.User{ID: 2}
	for _, change := range []struct {
		name  string
		apply func(boundBodiesFixture)
	}{
		{name: "denied member moved onto the readable one", apply: boundBodiesFixture.moveDeniedOntoReadable},
		{name: "readable member denied", apply: boundBodiesFixture.denyReadable},
	} {
		for _, report := range boundBodyReports {
			t.Run(change.name+"/"+report.name, func(t *testing.T) {
				f := newBoundBodiesFixture()
				unchanged := serveDirectAs(f.h.ServeHTTP, delegate, "REPORT", report.target, report.depth, report.body)
				if unchanged.Code != http.StatusMultiStatus || !strings.Contains(unchanged.Body.String(), "Readable") {
					t.Fatalf("before any change the report = %d without the readable member: %s", unchanged.Code, unchanged.Body.String())
				}

				f = newBoundBodiesFixture()
				f.events.beforeBodyRead = func() { change.apply(f) }
				f.contacts.beforeBodyRead = func() { change.apply(f) }
				rr := serveDirectAs(f.h.ServeHTTP, delegate, "REPORT", report.target, report.depth, report.body)

				if rr.Code != http.StatusMultiStatus {
					t.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
				}
				if f.events.batchResourceLookupCount+f.contacts.batchResourceLookupCount == 0 {
					t.Fatal("the report read no body, so the change never fell between its reads")
				}
				body := rr.Body.String()
				for _, leaked := range []string{"Secret", "Readable", "d-etag", "a-etag"} {
					if strings.Contains(body, leaked) {
						t.Fatalf("the report carries %q after the member changed under it:\n%s", leaked, body)
					}
				}
				if report.multigetHref != "" {
					decodeMultistatus(t, rr).responseForHref(t, report.multigetHref).assertResponseStatus(t, http.StatusNotFound)
				}
			})
		}
	}
}

// A member decided afresh after it changed is answered as it now is when the
// requester may still read it: the body and entity tag come from the read
// that decided it.
func TestReportAnswersARewrittenMemberAsItNowIs(t *testing.T) {
	delegate := &store.User{ID: 2}
	for _, report := range boundBodyReports {
		t.Run(report.name, func(t *testing.T) {
			f := newBoundBodiesFixture()
			rewritten := false
			rewrite := func() {
				if rewritten {
					return
				}
				rewritten = true
				f.events.events["5:a"].ETag = "a-etag-2"
				f.events.events["5:a"].RawICAL = buildCalendarObject(buildVEvent("a", "SUMMARY:Rewritten"))
				f.contacts.contacts["6:a"].ETag = "a-etag-2"
				f.contacts.contacts["6:a"].RawVCard = buildVCard("3.0", "UID:a", "FN:Rewritten")
			}
			f.events.beforeBodyRead = rewrite
			f.contacts.beforeBodyRead = rewrite

			rr := serveDirectAs(f.h.ServeHTTP, delegate, "REPORT", report.target, report.depth, report.body)

			body := rr.Body.String()
			if rr.Code != http.StatusMultiStatus || !strings.Contains(body, "Rewritten") || !strings.Contains(body, "a-etag-2") {
				t.Fatalf("status = %d, want the rewritten member with its new entity tag:\n%s", rr.Code, body)
			}
			if strings.Contains(body, "Secret") || strings.Contains(body, `"a-etag"`) {
				t.Fatalf("the report carries data it did not read with the member's decision:\n%s", body)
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
