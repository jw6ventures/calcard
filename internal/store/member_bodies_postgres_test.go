package store

import (
	"context"
	"strings"
	"testing"
)

// bodiesFixture is a calendar of three small events the tests read the
// bodies of.
type bodiesFixture struct {
	s          *Store
	calendarID int64
	// id holds each event's row id under its UID, which is also its name.
	id  map[string]int64
	ids []int64
}

func newBodiesFixture(t *testing.T, name string) bodiesFixture {
	t.Helper()
	s := newPostgresStore(t)
	ctx := context.Background()
	_, calendarID := newPostgresCalendar(t, s, name)
	f := bodiesFixture{s: s, calendarID: calendarID, id: map[string]int64{}}
	for _, uid := range []string{"a", "b", "c"} {
		written, err := s.PutCalendarObject(ctx, CalendarObjectWrite{
			CalendarID: calendarID, UID: uid, ResourceName: uid, RawICAL: postgresCalendarObject(uid, "small"), ETag: "etag-" + uid,
		})
		if err != nil {
			t.Fatalf("put %s: %v", uid, err)
		}
		f.id[uid] = written.Event.ID
		f.ids = append(f.ids, written.Event.ID)
	}
	return f
}

func (f bodiesFixture) read(t *testing.T, maxBytes int) MemberBodies[Event] {
	t.Helper()
	bodies, err := f.s.Events.ReadBodies(context.Background(), f.calendarID, f.ids, maxBytes)
	if err != nil {
		t.Fatalf("ReadBodies: %v", err)
	}
	return bodies
}

// A REPORT sizes its body reads from a metadata read taken before them. The
// byte cap must hold against the bodies as they are when they are read: rows
// that grew in between are capped by their current sizes, and a single body
// larger than the cap is still read alone, so the reads always progress.
func TestPostgres_ReadBodiesCapsByCurrentSize(t *testing.T) {
	f := newBodiesFixture(t, "bodies-cap")
	ctx := context.Background()
	if all := f.read(t, 1<<20); all.Read != 3 || len(all.Members) != 3 {
		t.Fatalf("small rows under a large cap = read %d, %d members; want all three", all.Read, len(all.Members))
	}
	// Grown after the caller would have sized its batch from their metadata.
	grown := strings.Repeat("x", 4000)
	if _, err := f.s.pool.ExecContext(ctx, `UPDATE events SET raw_ical = $1 || raw_ical WHERE calendar_id = $2`, grown, f.calendarID); err != nil {
		t.Fatal(err)
	}
	capped := f.read(t, 6000)
	if capped.Read != 1 || len(capped.Members) != 1 || len(capped.Members[0].Row.RawICAL) < 4000 {
		t.Fatalf("grown rows under a 6000-octet cap = read %d, %+v; want only the first body", capped.Read, capped.Members)
	}
	if capped.Members[0].Row.BodySize != len(capped.Members[0].Row.RawICAL) {
		t.Fatalf("BodySize = %d, want the current %d", capped.Members[0].Row.BodySize, len(capped.Members[0].Row.RawICAL))
	}
	f.ids = f.ids[1:]
	if oversized := f.read(t, 10); oversized.Read != 1 || len(oversized.Members) != 1 || oversized.Members[0].Row.RawICAL == "" {
		t.Fatalf("a body past the cap = read %d, %d members; want it read alone", oversized.Read, len(oversized.Members))
	}
	twice := f.read(t, 9000)
	if twice.Read != 2 || len(twice.Members) != 2 {
		t.Fatalf("two grown rows under a 9000-octet cap = read %d, %d members; want both", twice.Read, len(twice.Members))
	}
}

// Members come back in id order, each under the index of the id it holds,
// with its identity, size and stored time range beside its body; an id the
// calendar does not hold -- one no row has, or a row of another calendar --
// is settled without a row.
func TestPostgres_ReadBodiesSettlesIDsInOrder(t *testing.T) {
	f := newBodiesFixture(t, "bodies-order")
	_, otherCalendar := newPostgresCalendar(t, f.s, "bodies-order-other")
	elsewhere, err := f.s.PutCalendarObject(context.Background(), CalendarObjectWrite{
		CalendarID: otherCalendar, UID: "a", ResourceName: "a", RawICAL: postgresCalendarObject("a", "elsewhere"), ETag: "etag-elsewhere",
	})
	if err != nil {
		t.Fatal(err)
	}
	f.ids = []int64{f.id["c"], -1, elsewhere.Event.ID, f.id["a"]}
	bodies := f.read(t, 1<<20)
	if bodies.Read != 4 || len(bodies.Members) != 2 {
		t.Fatalf("read %d, %+v; want four ids settled, two rows found", bodies.Read, bodies.Members)
	}
	for i, want := range []struct {
		ref int
		uid string
	}{{0, "c"}, {3, "a"}} {
		got := bodies.Members[i]
		row := got.Row
		if got.Ref != want.ref || row.UID != want.uid || row.ResourceName != want.uid || row.ETag != "etag-"+want.uid || row.CalendarID != f.calendarID || row.ID != f.id[want.uid] {
			t.Fatalf("member %d = ref %d %+v; want ref %d holding %s", i, got.Ref, row, want.ref, want.uid)
		}
		if row.RawICAL != postgresCalendarObject(want.uid, "small") || row.BodySize != len(row.RawICAL) {
			t.Fatalf("member %d body = %q (size %d)", i, row.RawICAL, row.BodySize)
		}
		if row.DTStart == nil || row.DTStart.UTC().Format("20060102T150405Z") != "20240601T100000Z" || row.LastModified.IsZero() {
			t.Fatalf("member %d time range = %v, last modified %v; want the stored DTSTART", i, row.DTStart, row.LastModified)
		}
	}
	none, err := f.s.Events.ReadBodies(context.Background(), f.calendarID, nil, 10)
	if err != nil || none.Read != 0 || len(none.Members) != 0 {
		t.Fatalf("no ids = %+v, %v; want nothing read", none, err)
	}
}

// A legacy row stored before resource names were kept has an empty
// resource_name and is served under its UID; its metadata read returns it,
// and the body read must find it by the id that read returned, which no name
// lookup could.
func TestPostgres_ReadBodiesFindsALegacyRowWithoutAResourceName(t *testing.T) {
	f := newBodiesFixture(t, "bodies-legacy")
	ctx := context.Background()
	if _, err := f.s.pool.ExecContext(ctx, `UPDATE events SET resource_name = '' WHERE id = $1`, f.id["b"]); err != nil {
		t.Fatal(err)
	}
	f.ids = []int64{f.id["b"]}
	bodies := f.read(t, 1<<20)
	if bodies.Read != 1 || len(bodies.Members) != 1 || bodies.Members[0].Row.UID != "b" || bodies.Members[0].Row.RawICAL != postgresCalendarObject("b", "small") {
		t.Fatalf("legacy row = %+v; want its body", bodies)
	}
}

// Contacts are read and capped as events are.
func TestPostgres_ContactReadBodiesCapsByCurrentSize(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	user, err := s.Users.UpsertOAuthUser(ctx, "contact-bodies", "contact-bodies@example.test", "Contact", "Bodies")
	if err != nil {
		t.Fatal(err)
	}
	book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: user.ID, Name: "Bodies"})
	if err != nil {
		t.Fatal(err)
	}
	card := func(uid, note string) string {
		return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + uid + "\r\nNOTE:" + note + "\r\nEND:VCARD\r\n"
	}
	id := map[string]int64{}
	for _, uid := range []string{"a", "b"} {
		written, err := s.Contacts.Upsert(ctx, Contact{AddressBookID: book.ID, UID: uid, ResourceName: uid, RawVCard: card(uid, "small"), ETag: uid})
		if err != nil {
			t.Fatal(err)
		}
		id[uid] = written.ID
	}
	ids := []int64{id["b"], id["a"]}
	all, err := s.Contacts.ReadBodies(ctx, book.ID, ids, 1<<20)
	if err != nil || all.Read != 2 || len(all.Members) != 2 || all.Members[0].Row.UID != "b" || all.Members[1].Row.RawVCard != card("a", "small") {
		t.Fatalf("small cards = %+v, %v; want both in id order", all, err)
	}
	if _, err := s.pool.ExecContext(ctx, `UPDATE contacts SET raw_vcard = raw_vcard || $1 WHERE address_book_id = $2`, strings.Repeat("x", 4000), book.ID); err != nil {
		t.Fatal(err)
	}
	capped, err := s.Contacts.ReadBodies(ctx, book.ID, ids, 6000)
	if err != nil || capped.Read != 1 || len(capped.Members) != 1 || capped.Members[0].Ref != 0 || capped.Members[0].Row.BodySize != len(capped.Members[0].Row.RawVCard) || capped.Members[0].Row.AddressBookID != book.ID {
		t.Fatalf("grown cards under a 6000-octet cap = %+v, %v; want only the first", capped, err)
	}
}
