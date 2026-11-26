package store

import (
	"context"
	"strings"
	"testing"
)

// boundBodiesFixture is a calendar of three events the tests read the bodies
// of, with the refs a REPORT's metadata read and ACL decision would give them.
type boundBodiesFixture struct {
	s          *Store
	calendarID int64
	aclPath    string
	refs       []MemberBodyRef
}

func newBoundBodiesFixture(t *testing.T, name string) boundBodiesFixture {
	t.Helper()
	s := newPostgresStore(t)
	ctx := context.Background()
	_, calendarID := newPostgresCalendar(t, s, name)
	f := boundBodiesFixture{s: s, calendarID: calendarID, aclPath: "/dav/calendars/" + name}
	for _, uid := range []string{"a", "b", "c"} {
		if _, err := s.PutCalendarObject(ctx, CalendarObjectWrite{
			CalendarID: calendarID, UID: uid, ResourceName: uid, RawICAL: postgresCalendarObject(uid, "small"), ETag: "etag-" + uid,
		}); err != nil {
			t.Fatalf("put %s: %v", uid, err)
		}
	}
	rows, err := s.Events.ListMetadataByResourceNames(ctx, calendarID, []string{"a", "b", "c"})
	if err != nil || len(rows) != 3 {
		t.Fatalf("metadata = %d rows, %v", len(rows), err)
	}
	byName := map[string]Event{}
	for _, row := range rows {
		byName[row.ResourceName] = row
	}
	for _, uid := range []string{"a", "b", "c"} {
		f.refs = append(f.refs, MemberBodyRef{ResourceName: uid, ID: byName[uid].ID, ETag: byName[uid].ETag})
	}
	return f
}

func (f boundBodiesFixture) read(t *testing.T, maxBytes int) MemberBodies[Event] {
	t.Helper()
	bodies, err := f.s.Events.ReadBoundBodies(context.Background(), f.calendarID, f.aclPath, f.refs, maxBytes)
	if err != nil {
		t.Fatalf("ReadBoundBodies: %v", err)
	}
	return bodies
}

// A REPORT sizes its body reads from a metadata read taken before them. The
// byte cap must hold against the bodies as they are when they are read: rows
// that grew in between -- here in place, under the entity tags the refs bind
// -- are capped by their current sizes, one body past the cap at most, and a
// single body larger than the cap is still read alone, so the reads always
// progress.
func TestPostgres_ReadBoundBodiesCapsByCurrentSize(t *testing.T) {
	f := newBoundBodiesFixture(t, "bodies-cap")
	ctx := context.Background()
	if all := f.read(t, 1<<20); all.Read != 3 || len(all.Members) != 3 {
		t.Fatalf("small rows under a large cap = read %d, %d members; want all three", all.Read, len(all.Members))
	}
	grown := strings.Repeat("x", 4000)
	if _, err := f.s.pool.ExecContext(ctx, `UPDATE events SET raw_ical = $1 || raw_ical WHERE calendar_id = $2`, grown, f.calendarID); err != nil {
		t.Fatal(err)
	}
	capped := f.read(t, 6000)
	if capped.Read != 1 || len(capped.Members) != 1 || !capped.Members[0].Bound || len(capped.Members[0].Row.RawICAL) < 4000 {
		t.Fatalf("grown rows under a 6000-octet cap = read %d, %+v; want only the first body", capped.Read, capped.Members)
	}
	if capped.Members[0].Row.BodySize != len(capped.Members[0].Row.RawICAL) {
		t.Fatalf("BodySize = %d, want the current %d", capped.Members[0].Row.BodySize, len(capped.Members[0].Row.RawICAL))
	}
	f.refs = f.refs[1:]
	if oversized := f.read(t, 10); oversized.Read != 1 || len(oversized.Members) != 1 || oversized.Members[0].Row.RawICAL == "" {
		t.Fatalf("a body past the cap = read %d, %d members; want it read alone", oversized.Read, len(oversized.Members))
	}
	twice := f.read(t, 9000)
	if twice.Read != 2 || len(twice.Members) != 2 {
		t.Fatalf("two grown rows under a 9000-octet cap = read %d, %d members; want both", twice.Read, len(twice.Members))
	}
}

// A body is returned only under the decision its ref records: the row the
// name holds must still be the one the ref names, at the entity tag it names,
// and the ACL entries at the member's path and the collection's must be the
// ones the decision read. Otherwise the row comes back without its body, its
// current identity and size beside it, and a name nothing holds any more is
// settled without a row.
func TestPostgres_ReadBoundBodiesBindsVersionAndACL(t *testing.T) {
	f := newBoundBodiesFixture(t, "bodies-bind")
	ctx := context.Background()
	if _, err := f.s.PutCalendarObject(ctx, CalendarObjectWrite{
		CalendarID: f.calendarID, UID: "a", ResourceName: "a", RawICAL: postgresCalendarObject("a", "changed"), ETag: "etag-a2",
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.ACLEntries.SetACL(ctx, MemberStatePath(f.aclPath, "b"), []ACLEntry{{PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.pool.ExecContext(ctx, `DELETE FROM events WHERE calendar_id = $1 AND resource_name = 'c'`, f.calendarID); err != nil {
		t.Fatal(err)
	}
	f.refs = append(f.refs, MemberBodyRef{ResourceName: "missing"})
	bodies := f.read(t, 1<<20)
	if bodies.Read != 4 || len(bodies.Members) != 2 {
		t.Fatalf("read %d, %+v; want four refs settled, two rows found", bodies.Read, bodies.Members)
	}
	for _, member := range bodies.Members {
		if member.Bound || member.Row.RawICAL != "" {
			t.Fatalf("ref %d came back bound=%v with %d octets; want it unbound, without its body", member.Ref, member.Bound, len(member.Row.RawICAL))
		}
	}
	if changed := bodies.Members[0]; changed.Ref != 0 || changed.Row.ETag != "etag-a2" || changed.Row.BodySize == 0 {
		t.Fatalf("rewritten row = %+v; want its current entity tag and size", changed)
	}

	// Refs taken afresh -- the rewritten row's tag, the entries now at b --
	// bind again.
	entries, err := f.s.ACLEntries.ListByResources(ctx, []string{f.aclPath, MemberStatePath(f.aclPath, "b")})
	if err != nil {
		t.Fatal(err)
	}
	f.refs[0].ETag = "etag-a2"
	f.refs[1].ACL = MemberACLFingerprint(f.aclPath, entries)
	rebound := f.read(t, 1<<20)
	if rebound.Read != 4 || len(rebound.Members) != 2 || !rebound.Members[0].Bound || !rebound.Members[1].Bound || rebound.Members[1].Row.RawICAL == "" {
		t.Fatalf("refs taken afresh = read %d, %+v; want both rows bound with their bodies", rebound.Read, rebound.Members)
	}

	// An entry added at the collection unbinds every ref taken before it.
	if err := f.s.ACLEntries.SetACL(ctx, f.aclPath, []ACLEntry{{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"}}); err != nil {
		t.Fatal(err)
	}
	for _, member := range f.read(t, 1<<20).Members {
		if member.Bound {
			t.Fatalf("ref %d stayed bound across a collection ACL change", member.Ref)
		}
	}
}
