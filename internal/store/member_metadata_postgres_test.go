package store

import (
	"context"
	"strings"
	"testing"
)

// The metadata reads a REPORT answers entity tags from return each member's
// identity, entity tag and stamp with its body left out and its stored size
// in BodySize -- the size of the body as written, for a large body PostgreSQL
// keeps compressed out of line as for a small one -- and the change stream
// reads its members the same way.
func TestPostgres_MetadataReadsLeaveTheBodyOut(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	_, calendarID := newPostgresCalendar(t, s, "metadata")
	bodies := map[string]string{
		"small": postgresCalendarObject("small", "small"),
		"large": postgresCalendarObject("large", strings.Repeat("compressible ", 40000)),
	}
	for _, uid := range []string{"small", "large"} {
		if _, err := s.PutCalendarObject(ctx, CalendarObjectWrite{
			CalendarID: calendarID, UID: uid, ResourceName: uid, RawICAL: bodies[uid], ETag: "etag-" + uid,
		}); err != nil {
			t.Fatalf("put %s: %v", uid, err)
		}
	}
	checkEvents := func(read string, events []Event, want ...string) {
		t.Helper()
		if len(events) != len(want) {
			t.Fatalf("%s = %d events, want %v", read, len(events), want)
		}
		for _, event := range events {
			body, ok := bodies[event.ResourceName]
			if !ok || event.ID == 0 || event.CalendarID != calendarID || event.UID != event.ResourceName || event.LastModified.IsZero() {
				t.Fatalf("%s returned %+v", read, event)
			}
			if event.RawICAL != "" || event.Summary != nil || event.BodySize != len(body) || event.ETag != "etag-"+event.UID {
				t.Fatalf("%s returned %s with body %d octets, size %d, etag %q; want no body, size %d, etag-%s", read, event.UID, len(event.RawICAL), event.BodySize, event.ETag, len(body), event.UID)
			}
		}
	}

	page, err := s.Events.ListMetadataForCalendarPageAfter(ctx, calendarID, 0, 10, EventFilter{})
	if err != nil {
		t.Fatal(err)
	}
	checkEvents("ListMetadataForCalendarPageAfter", page, "small", "large")
	named, err := s.Events.ListMetadataByResourceNames(ctx, calendarID, []string{"large", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	checkEvents("ListMetadataByResourceNames", named, "large")
	changes, err := s.Events.ListChangesAfter(ctx, calendarID, SyncCursor{}, false, 10)
	if err != nil {
		t.Fatal(err)
	}
	checkEvents("ListChangesAfter", changes.Members, "small", "large")
	large := named[0]
	full, err := s.Events.ReadBoundBodies(ctx, calendarID, "/dav/calendars/metadata", []MemberBodyRef{{ResourceName: "large", ID: large.ID, ETag: large.ETag}}, 1)
	if err != nil || full.Read != 1 || len(full.Members) != 1 || !full.Members[0].Bound || full.Members[0].Row.RawICAL != bodies["large"] {
		t.Fatalf("ReadBoundBodies = %+v, %v; want the stored body", full, err)
	}
}

func TestPostgres_ContactMetadataReadsLeaveTheBodyOut(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := context.Background()
	small, large := f.write("small"), f.write("large")
	large.RawVCard = strings.Replace(large.RawVCard, "END:VCARD", "NOTE:"+strings.Repeat("compressible ", 40000)+"\r\nEND:VCARD", 1)
	bodies := map[string]string{"small": small.RawVCard, "large": large.RawVCard}
	outcomes, err := f.s.PutContactObjects(ctx, []ContactObjectWrite{small, large})
	if err != nil {
		t.Fatal(err)
	}
	for _, outcome := range outcomes {
		if outcome.Err != nil {
			t.Fatal(outcome.Err)
		}
	}
	checkContacts := func(read string, contacts []Contact, want ...string) {
		t.Helper()
		if len(contacts) != len(want) {
			t.Fatalf("%s = %d contacts, want %v", read, len(contacts), want)
		}
		for _, contact := range contacts {
			body, ok := bodies[contact.ResourceName]
			if !ok || contact.ID == 0 || contact.AddressBookID != f.bookID || contact.UID != contact.ResourceName || contact.LastModified.IsZero() {
				t.Fatalf("%s returned %+v", read, contact)
			}
			if contact.RawVCard != "" || contact.DisplayName != nil || contact.BodySize != len(body) || contact.ETag != "etag-"+contact.UID {
				t.Fatalf("%s returned %s with body %d octets, size %d, etag %q; want no body, size %d, etag-%s", read, contact.UID, len(contact.RawVCard), contact.BodySize, contact.ETag, len(body), contact.UID)
			}
		}
	}

	page, err := f.s.Contacts.ListMetadataForBookPageAfter(ctx, f.bookID, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	checkContacts("ListMetadataForBookPageAfter", page, "small", "large")
	named, err := f.s.Contacts.ListMetadataByResourceNames(ctx, f.bookID, []string{"large", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	checkContacts("ListMetadataByResourceNames", named, "large")
	changes, err := f.s.Contacts.ListChangesAfter(ctx, f.bookID, SyncCursor{}, false, 10)
	if err != nil {
		t.Fatal(err)
	}
	checkContacts("ListChangesAfter", changes.Members, "small", "large")
	largeRow := named[0]
	full, err := f.s.Contacts.ReadBoundBodies(ctx, f.bookID, "/dav/addressbooks/metadata", []MemberBodyRef{{ResourceName: "large", ID: largeRow.ID, ETag: largeRow.ETag}}, 1)
	if err != nil || full.Read != 1 || len(full.Members) != 1 || !full.Members[0].Bound || full.Members[0].Row.RawVCard != bodies["large"] {
		t.Fatalf("ReadBoundBodies = %+v, %v; want the stored body", full, err)
	}
}
