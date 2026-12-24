package store

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
)

// snapshotFixture is a calendar holding two events, "a" with an ACL of its
// own and "b", with a grant on the calendar, and a second, empty calendar for
// "a" to move into.
type snapshotFixture struct {
	s            *Store
	db           *sql.DB
	userID       int64
	from, to     int64
	fromPath     string
	toPath       string
	memberPath   string
	originalBody string
	// ids are a's and b's row ids, in that order.
	ids []int64
}

func newSnapshotFixture(t *testing.T) snapshotFixture {
	t.Helper()
	db := newPostgresPool(t)
	s := New(db)
	ctx := context.Background()
	userID, from := newPostgresCalendar(t, s, "snapshot-from")
	_, to := newPostgresCalendar(t, s, "snapshot-to")
	f := snapshotFixture{
		s: s, db: db, userID: userID, from: from, to: to,
		fromPath:     "/dav/calendars/" + strconv.FormatInt(from, 10),
		toPath:       "/dav/calendars/" + strconv.FormatInt(to, 10),
		originalBody: postgresCalendarObject("b", "original"),
	}
	f.memberPath = MemberStatePath(f.fromPath, "a")
	for _, uid := range []string{"a", "b"} {
		body := postgresCalendarObject("a", "a")
		if uid == "b" {
			body = f.originalBody
		}
		written, err := s.PutCalendarObject(ctx, CalendarObjectWrite{CalendarID: from, UID: uid, ResourceName: uid, RawICAL: body, ETag: "etag-" + uid})
		if err != nil {
			t.Fatalf("put %s: %v", uid, err)
		}
		f.ids = append(f.ids, written.Event.ID)
	}
	if err := s.ACLEntries.SetACL(ctx, f.fromPath, []ACLEntry{{PrincipalHref: "/dav/principals/99/", IsGrant: true, Privilege: "read"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.ACLEntries.SetACL(ctx, f.memberPath, []ACLEntry{{PrincipalHref: "/dav/principals/98/", IsGrant: true, Privilege: "read"}}); err != nil {
		t.Fatal(err)
	}
	return f
}

// Every read a request makes inside its snapshot sees the database as of the
// snapshot's first read: a MOVE, an ACL change and a body rewrite committed on
// other connections mid-request change none of them, so an access decision and
// the data it admits cannot come from different states.
func TestPostgres_ReadSnapshotHidesConcurrentCommits(t *testing.T) {
	f := newSnapshotFixture(t)
	background := context.Background()
	ctx, release, err := f.s.ReadSnapshot(background)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if ev, err := f.s.Events.GetByResourceName(ctx, f.from, "a"); err != nil || ev == nil {
		t.Fatalf("a before the move = %v, %v", ev, err)
	}
	before, err := f.s.Calendars.GetAccessible(ctx, f.from, f.userID)
	if err != nil || before == nil {
		t.Fatalf("calendar before the commits = %v, %v", before, err)
	}

	if err := f.s.MoveEventAndState(background, f.from, f.to, "a", "a", f.memberPath, MemberStatePath(f.toPath, "a"), ""); err != nil {
		t.Fatalf("move: %v", err)
	}
	if err := f.s.ACLEntries.SetACL(background, f.fromPath, []ACLEntry{{PrincipalHref: "/dav/principals/99/", IsGrant: false, Privilege: "read"}}); err != nil {
		t.Fatalf("set ACL: %v", err)
	}
	if _, err := f.s.PutCalendarObject(background, CalendarObjectWrite{CalendarID: f.from, UID: "b", ResourceName: "b", RawICAL: postgresCalendarObject("b", "rewritten"), ETag: "etag-b2"}); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	// The commits are visible outside the snapshot.
	if moved, err := f.s.Events.GetByResourceName(background, f.to, "a"); err != nil || moved == nil {
		t.Fatalf("a outside the snapshot = %v, %v; want it moved", moved, err)
	}

	if ev, err := f.s.Events.GetByResourceName(ctx, f.from, "a"); err != nil || ev == nil {
		t.Fatalf("a in the snapshot = %v, %v; want it still in the source calendar", ev, err)
	}
	if ev, err := f.s.Events.GetByResourceName(ctx, f.to, "a"); err != nil || ev != nil {
		t.Fatalf("a in the destination in the snapshot = %+v, %v; want nothing", ev, err)
	}
	entries, err := f.s.ACLEntries.ListByResources(ctx, []string{f.fromPath, f.memberPath, MemberStatePath(f.toPath, "a")})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("ACL in the snapshot = %+v; want the calendar grant and a's entry, at their old paths", entries)
	}
	for _, entry := range entries {
		if !entry.IsGrant || (entry.ResourcePath != f.fromPath && entry.ResourcePath != f.memberPath) {
			t.Fatalf("ACL entry in the snapshot = %+v; want the entries as they were", entry)
		}
	}
	bodies, err := f.s.Events.ReadBodies(ctx, f.from, f.ids, 1<<20)
	if err != nil || len(bodies.Members) != 2 || bodies.Members[1].Row.RawICAL != f.originalBody || bodies.Members[1].Row.ETag != "etag-b" {
		t.Fatalf("bodies in the snapshot = %+v, %v; want a and b's original body", bodies, err)
	}
	changes, err := f.s.Events.ListChangesAfter(ctx, f.from, SyncCursor{}, true, 10)
	if err != nil || len(changes.Members) != 2 || len(changes.Removals) != 0 {
		t.Fatalf("change stream in the snapshot = %+v, %v; want both members and no removal", changes, err)
	}
	access, err := f.s.Calendars.GetAccessible(ctx, f.from, f.userID)
	if err != nil || access == nil || access.CTag != before.CTag {
		t.Fatalf("calendar in the snapshot = %+v, %v; want its ctag %d unchanged", access, err, before.CTag)
	}
	if now, err := f.s.Calendars.GetByID(background, f.from); err != nil || now.CTag == before.CTag {
		t.Fatalf("calendar outside the snapshot = %+v, %v; want its ctag moved past %d", now, err, before.CTag)
	}
}

// A snapshot holds one connection, and nothing read inside it takes another:
// with a pool of one connection every DAV read still completes, and every
// write fails at once with ErrWriteInReadSnapshot instead of waiting for a
// connection the request itself holds.
func TestPostgres_ReadSnapshotUsesOneConnectionAndRefusesWrites(t *testing.T) {
	f := newSnapshotFixture(t)
	f.db.SetMaxOpenConns(1)
	deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx, release, err := f.s.ReadSnapshot(deadline)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	reads := map[string]func() error{
		"Users.GetByID":            func() error { _, err := f.s.Users.GetByID(ctx, f.userID); return err },
		"Calendars.ListAccessible": func() error { _, err := f.s.Calendars.ListAccessible(ctx, f.userID); return err },
		"Calendars.GetAccessible":  func() error { _, err := f.s.Calendars.GetAccessible(ctx, f.from, f.userID); return err },
		"Events.ListMetadata":      func() error { _, err := f.s.Events.ListMetadataByResourceNames(ctx, f.from, []string{"a"}); return err },
		"Events.ListPage": func() error {
			_, err := f.s.Events.ListForCalendarPageAfter(ctx, f.from, 0, 10, EventFilter{})
			return err
		},
		"Events.ReadBodies":           func() error { _, err := f.s.Events.ReadBodies(ctx, f.from, f.ids, 1<<20); return err },
		"Events.ListChangesAfter":     func() error { _, err := f.s.Events.ListChangesAfter(ctx, f.from, SyncCursor{}, true, 10); return err },
		"AddressBooks.ListAccessible": func() error { _, err := f.s.AddressBooks.ListAccessible(ctx, f.userID); return err },
		"Contacts.ListWithBirthdays":  func() error { _, err := f.s.Contacts.ListWithBirthdaysByUserLimit(ctx, f.userID, 10); return err },
		"Contacts.ListChangesAfter":   func() error { _, err := f.s.Contacts.ListChangesAfter(ctx, 1, SyncCursor{}, true, 10); return err },
		"ACLEntries.ListByResources":  func() error { _, err := f.s.ACLEntries.ListByResources(ctx, []string{f.fromPath}); return err },
		"ACLEntries.ListByLeadingResources": func() error {
			_, err := f.s.ACLEntries.ListByLeadingResources(ctx, []string{f.fromPath}, 10)
			return err
		},
		"ACLEntries.ListByPrincipals":    func() error { _, err := f.s.ACLEntries.ListByPrincipals(ctx, []string{"DAV:all"}); return err },
		"Locks.ListByResources":          func() error { _, err := f.s.Locks.ListByResources(ctx, []string{f.memberPath}); return err },
		"Locks.ListByResourcePrefix":     func() error { _, err := f.s.Locks.ListByResourcePrefix(ctx, f.fromPath); return err },
		"Locks.ListByResourcePrefixes":   func() error { _, err := f.s.Locks.ListByResourcePrefixes(ctx, []string{f.fromPath}); return err },
		"DeadProperties.ListByResources": func() error { _, err := f.s.DeadProperties.ListByResources(ctx, []string{f.fromPath}); return err },
		"DeadProperties.Selected": func() error {
			_, err := f.s.DeadProperties.ListByResourcesSelected(ctx, []string{f.fromPath}, nil, nil, 100)
			return err
		},
		"Store.CheckLocks": func() error { return f.s.CheckLocks(ctx, []LockPrecondition{NewLockPrecondition(f.memberPath)}) },
		"Store.ReadContactListing": func() error {
			return f.s.ReadContactListing(ctx, func(l *ContactListing) error {
				_, err := l.Page(ctx, 1, ContactSelection{Except: true}, 10, 0)
				return err
			})
		},
		"Sessions.GetByID":             func() error { _, err := f.s.Sessions.GetByID(ctx, "missing"); return err },
		"AppPasswords.FindValidByUser": func() error { _, err := f.s.AppPasswords.FindValidByUser(ctx, f.userID); return err },
	}
	for name, read := range reads {
		if err := read(); err != nil {
			t.Errorf("%s in a snapshot on a one-connection pool: %v", name, err)
		}
	}

	writes := map[string]func() error{
		"Store.BeginTx": func() error { _, err := f.s.BeginTx(ctx, nil); return err },
		"Store.PutCalendarObject": func() error {
			_, err := f.s.PutCalendarObject(ctx, CalendarObjectWrite{CalendarID: f.from, UID: "c", RawICAL: postgresCalendarObject("c", "c"), ETag: "c"})
			return err
		},
		"Events.Upsert": func() error {
			_, err := f.s.Events.Upsert(ctx, Event{CalendarID: f.from, UID: "d", RawICAL: postgresCalendarObject("d", "d"), ETag: "d"})
			return err
		},
		"Calendars.Create":  func() error { _, err := f.s.Calendars.Create(ctx, Calendar{UserID: f.userID, Name: "x"}); return err },
		"Calendars.Delete":  func() error { return f.s.Calendars.Delete(ctx, f.userID, f.to) },
		"ACLEntries.SetACL": func() error { return f.s.ACLEntries.SetACL(ctx, f.fromPath, nil) },
		"DeadProperties.Apply": func() error {
			return f.s.DeadProperties.Apply(ctx, f.fromPath, []DeadPropertyMutation{{NamespaceURI: "urn:x", LocalName: "y"}})
		},
		"Locks.Refresh":          func() error { _, err := f.s.Locks.Refresh(ctx, "token", 60, time.Now().Add(time.Minute)); return err },
		"Locks.DeleteExpired":    func() error { _, err := f.s.Locks.DeleteExpired(ctx); return err },
		"Sessions.Create":        func() error { _, err := f.s.Sessions.Create(ctx, Session{ID: "s", UserID: f.userID}); return err },
		"Sessions.TouchLastSeen": func() error { return f.s.Sessions.TouchLastSeen(ctx, "s") },
		"DigestNonces.Consume": func() error {
			_, err := f.s.DigestNonces.Consume(ctx, 1, "nonce", 1, time.Now().Add(time.Minute))
			return err
		},
		"Users.UpsertOAuthUser": func() error { _, err := f.s.Users.UpsertOAuthUser(ctx, "s", "e@example.test", "F", "F"); return err },
		"MoveEventAndState": func() error {
			return f.s.MoveEventAndState(ctx, f.from, f.to, "a", "a", f.memberPath, MemberStatePath(f.toPath, "a"), "")
		},
	}
	for name, write := range writes {
		if err := write(); !errors.Is(err, ErrWriteInReadSnapshot) {
			t.Errorf("%s in a snapshot = %v; want ErrWriteInReadSnapshot", name, err)
		}
	}
	if err := deadline.Err(); err != nil {
		t.Fatalf("the snapshot's reads and refusals took until %v", err)
	}
}

// A nested ReadSnapshot shares the outer transaction: it returns the context
// it was given, opens no connection, and its release leaves the outer
// snapshot open.
func TestPostgres_NestedReadSnapshotReusesTheTransaction(t *testing.T) {
	f := newSnapshotFixture(t)
	f.db.SetMaxOpenConns(1)
	deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	outer, releaseOuter, err := f.s.ReadSnapshot(deadline)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseOuter()
	inner, releaseInner, err := f.s.ReadSnapshot(outer)
	if err != nil {
		t.Fatal(err)
	}
	if inner != outer {
		t.Fatal("a nested ReadSnapshot returned a new context")
	}
	if snapshotOf(inner).tx != snapshotOf(outer).tx {
		t.Fatal("a nested ReadSnapshot opened a second transaction")
	}
	releaseInner()
	if ev, err := f.s.Events.GetByResourceName(outer, f.from, "a"); err != nil || ev == nil {
		t.Fatalf("outer snapshot after the inner release = %v, %v; want it still open", ev, err)
	}
	if stats := f.db.Stats(); stats.InUse != 1 {
		t.Fatalf("pool in use = %d; want the one snapshot connection", stats.InUse)
	}
}

// Release ends the snapshot and returns its connection to the pool, however
// often it is called; reads through the released context fail rather than
// fall back to another connection. A Store without a database opens no
// snapshot.
func TestPostgres_ReadSnapshotReleaseIsIdempotent(t *testing.T) {
	f := newSnapshotFixture(t)
	idle := f.db.Stats().InUse
	ctx, release, err := f.s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.Events.GetByResourceName(ctx, f.from, "a"); err != nil {
		t.Fatal(err)
	}
	if stats := f.db.Stats(); stats.InUse != idle+1 {
		t.Fatalf("pool in use with a snapshot open = %d; want %d", stats.InUse, idle+1)
	}
	release()
	release()
	if stats := f.db.Stats(); stats.InUse != idle {
		t.Fatalf("pool in use after release = %d; want %d", stats.InUse, idle)
	}
	if _, err := f.s.Events.GetByResourceName(ctx, f.from, "a"); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("read through a released snapshot = %v; want sql.ErrTxDone", err)
	}

	background := context.Background()
	unwired, releaseUnwired, err := (&Store{}).ReadSnapshot(background)
	if err != nil || unwired != background {
		t.Fatalf("snapshot of a store without a database = %v, %v; want the context unchanged", unwired, err)
	}
	releaseUnwired()
}

// Goroutines reading through one snapshot context share its one connection
// without colliding: each statement waits for the rows before it to be
// closed, so none fails with lib/pq's query-in-progress error, and all of
// them read the same snapshot.
func TestPostgres_ReadSnapshotServesConcurrentReaders(t *testing.T) {
	f := newSnapshotFixture(t)
	deadline, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ctx, release, err := f.s.ReadSnapshot(deadline)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	reads := []func() error{
		func() error {
			page, err := f.s.Events.ListForCalendarPageAfter(ctx, f.from, 0, 10, EventFilter{})
			if err == nil && len(page) != 2 {
				err = errors.New("page of " + strconv.Itoa(len(page)) + " events")
			}
			return err
		},
		func() error {
			ev, err := f.s.Events.GetByResourceName(ctx, f.from, "a")
			if err == nil && ev == nil {
				err = errors.New("a not found")
			}
			return err
		},
		func() error {
			bodies, err := f.s.Events.ReadBodies(ctx, f.from, f.ids, 1<<20)
			if err == nil && len(bodies.Members) != 2 {
				err = errors.New(strconv.Itoa(len(bodies.Members)) + " bodies")
			}
			return err
		},
		func() error {
			_, err := f.s.Events.ListChangesAfter(ctx, f.from, SyncCursor{}, true, 10)
			return err
		},
		func() error {
			_, err := f.s.ACLEntries.ListByResources(ctx, []string{f.fromPath, f.memberPath})
			return err
		},
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8*len(reads))
	for range 8 {
		for _, read := range reads {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if err := read(); err != nil {
						errs <- err
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent read in one snapshot: %v", err)
	}
}
