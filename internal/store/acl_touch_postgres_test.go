package store

import (
	"context"
	"database/sql"
	"strconv"
	"testing"
	"time"
)

// aclTouchFixture is one collection with members whose ACL changes the tests
// apply, read through the change stream sync-collection serves.
type aclTouchFixture struct {
	s              *Store
	pool           *sql.DB
	collectionPath string
	table          string
	memberTable    string
	collectionCol  string
	id             int64
	members        int
	memberPath     func(n int) string
	changesAfter   func(ctx context.Context, after SyncCursor, limit int) (members int, more bool, err error)
}

const aclTouchMembers = 36

func newCalendarACLTouchFixture(t *testing.T, members int) *aclTouchFixture {
	t.Helper()
	pool := newPostgresPool(t)
	s := New(pool)
	ctx := context.Background()
	userID := seedACLTouchUser(t, pool)
	var calendarID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO calendars (user_id, name) VALUES ($1, 'Shared') RETURNING id`, userID).Scan(&calendarID); err != nil {
		t.Fatalf("seed calendar: %v", err)
	}
	if err := seedACLTouchEvents(ctx, pool, calendarID, members); err != nil {
		t.Fatalf("seed events: %v", err)
	}
	collectionPath := "/dav/calendars/" + strconv.FormatInt(calendarID, 10)
	return &aclTouchFixture{
		s: s, pool: pool, table: "calendars", memberTable: "events", collectionCol: "calendar_id", id: calendarID, members: members,
		collectionPath: collectionPath,
		memberPath:     func(n int) string { return collectionPath + "/event-" + strconv.Itoa(n) + ".ics" },
		changesAfter: func(ctx context.Context, after SyncCursor, limit int) (int, bool, error) {
			page, err := s.Events.ListChangesAfter(ctx, calendarID, after, true, limit)
			return len(page.Members), page.More, err
		},
	}
}

func newAddressBookACLTouchFixture(t *testing.T, members int) *aclTouchFixture {
	t.Helper()
	pool := newPostgresPool(t)
	s := New(pool)
	ctx := context.Background()
	userID := seedACLTouchUser(t, pool)
	var bookID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO address_books (user_id, name) VALUES ($1, 'Shared') RETURNING id`, userID).Scan(&bookID); err != nil {
		t.Fatalf("seed address book: %v", err)
	}
	if _, err := pool.ExecContext(ctx, `
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag)
SELECT $1, 'card-' || n, 'card-' || n, 'BEGIN:VCARD' || chr(13) || chr(10) || 'VERSION:3.0' || chr(13) || chr(10) || 'UID:card-' || n || chr(13) || chr(10) || 'FN:Card ' || n || chr(13) || chr(10) || 'END:VCARD' || chr(13) || chr(10), 'etag-' || n
FROM generate_series(1, $2) AS n`, bookID, members); err != nil {
		t.Fatalf("seed contacts: %v", err)
	}
	collectionPath := "/dav/addressbooks/" + strconv.FormatInt(bookID, 10)
	return &aclTouchFixture{
		s: s, pool: pool, table: "address_books", memberTable: "contacts", collectionCol: "address_book_id", id: bookID, members: members,
		collectionPath: collectionPath,
		memberPath:     func(n int) string { return collectionPath + "/card-" + strconv.Itoa(n) },
		changesAfter: func(ctx context.Context, after SyncCursor, limit int) (int, bool, error) {
			page, err := s.Contacts.ListChangesAfter(ctx, bookID, after, true, limit)
			return len(page.Members), page.More, err
		},
	}
}

func seedACLTouchUser(t *testing.T, pool *sql.DB) int64 {
	t.Helper()
	var userID int64
	if err := pool.QueryRowContext(context.Background(), `INSERT INTO users (oauth_subject, primary_email) VALUES ('acl-touch', 'acl-touch@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	return userID
}

// seedACLTouchEvents inserts members events into the calendar in one
// statement, with the calendar's CTag moved once for all of them so seeding a
// large calendar stays linear.
func seedACLTouchEvents(ctx context.Context, pool *sql.DB, calendarID int64, members int) error {
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := deferCalendarCTagTx(ctx, tx, calendarID, func() error {
		_, err := tx.ExecContext(ctx, `
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag)
SELECT $1, 'event-' || n, 'event-' || n || '.ics', 'BEGIN:VCALENDAR' || chr(13) || chr(10) || 'VERSION:2.0' || chr(13) || chr(10) || 'PRODID:-//acl-touch//EN' || chr(13) || chr(10) || 'BEGIN:VEVENT' || chr(13) || chr(10) || 'UID:event-' || n || chr(13) || chr(10) || 'DTSTAMP:20260101T000000Z' || chr(13) || chr(10) || 'DTSTART:20260115T100000Z' || chr(13) || chr(10) || 'END:VEVENT' || chr(13) || chr(10) || 'END:VCALENDAR' || chr(13) || chr(10), 'etag-' || n
FROM generate_series(1, $2) AS n`, calendarID, members)
		return err
	}); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE calendars SET ctag = ctag + 1 WHERE id = $1`, calendarID); err != nil {
		return err
	}
	return tx.Commit()
}

// version is the collection's CTag and sync token.
func (f *aclTouchFixture) version(t *testing.T) (ctag int64, token time.Time) {
	t.Helper()
	if err := f.pool.QueryRowContext(context.Background(), `SELECT ctag, updated_at FROM `+f.table+` WHERE id = $1`, f.id).Scan(&ctag, &token); err != nil {
		t.Fatalf("read %s %d: %v", f.table, f.id, err)
	}
	return ctag, token
}

// checkSyncAfterChange checks what a collection's change stream reports after
// an ACL change that touched want members: a client holding the token from
// before the change is told of each of them, a client holding the token handed
// out after it is told of nothing, and no member is stamped past that token.
func (f *aclTouchFixture) checkSyncAfterChange(t *testing.T, change string, ctagBefore int64, tokenBefore time.Time, want int) time.Time {
	t.Helper()
	ctx := context.Background()
	ctagAfter, tokenAfter := f.version(t)
	if ctagAfter == ctagBefore {
		t.Errorf("%s left the CTag at %d", change, ctagAfter)
	}
	if !tokenAfter.After(tokenBefore) {
		t.Errorf("%s moved the sync token from %s to %s, want later", change, tokenBefore.Format(time.RFC3339Nano), tokenAfter.Format(time.RFC3339Nano))
	}
	var stampedPastToken int
	if err := f.pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+f.memberTable+` WHERE `+f.collectionCol+` = $1 AND last_modified > $2`, f.id, tokenAfter).Scan(&stampedPastToken); err != nil {
		t.Fatalf("count members stamped past the token: %v", err)
	}
	if stampedPastToken != 0 {
		t.Errorf("after %s, %d members are stamped past the collection's sync token", change, stampedPastToken)
	}
	reported, more, err := f.changesAfter(ctx, SyncCursorAt(tokenBefore), f.members+10)
	if err != nil {
		t.Fatalf("sync from the token before %s: %v", change, err)
	}
	if reported != want || more {
		t.Errorf("a sync from the token before %s reports %d members (more %v), want %d", change, reported, more, want)
	}
	reported, more, err = f.changesAfter(ctx, SyncCursorAt(tokenAfter), f.members+10)
	if err != nil {
		t.Fatalf("sync from the token after %s: %v", change, err)
	}
	if reported != 0 || more {
		t.Errorf("a sync from the token after %s reports %d members (more %v), want none", change, reported, more)
	}
	return tokenAfter
}

// A change to a collection's ACL touches every member so that sync clients
// re-read what the change may let them read, and hands out a token past every
// member it touched: sharing, revoking and sharing again in turn, each from the
// token the last one handed out.
func TestPostgres_CollectionACLChangeReportsEveryMemberOnceToSync(t *testing.T) {
	for name, newFixture := range map[string]func(*testing.T, int) *aclTouchFixture{
		"calendar":     newCalendarACLTouchFixture,
		"address book": newAddressBookACLTouchFixture,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, aclTouchMembers)
			ctx := context.Background()
			const sharee = "/dav/principals/77/"
			share := func() error {
				return f.s.ACLEntries.SetACL(ctx, f.collectionPath, []ACLEntry{{PrincipalHref: sharee, IsGrant: true, Privilege: "read"}})
			}
			revoke := func() error {
				return f.s.ACLEntries.RevokePrincipalGrants(ctx, f.collectionPath, sharee, []string{"read"})
			}
			_, token := f.version(t)
			for _, step := range []struct {
				name  string
				apply func() error
			}{
				{name: "sharing", apply: share},
				{name: "revoking", apply: revoke},
				{name: "sharing again", apply: share},
			} {
				ctagBefore, tokenBefore := f.version(t)
				if !tokenBefore.Equal(token) {
					t.Fatalf("before %s the sync token is %s, want the %s the last change handed out", step.name, tokenBefore.Format(time.RFC3339Nano), token.Format(time.RFC3339Nano))
				}
				if err := step.apply(); err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
				token = f.checkSyncAfterChange(t, step.name, ctagBefore, tokenBefore, f.members)
			}
		})
	}
}

// A change to one member's ACL, or a revocation of grants on some members,
// tells sync clients of those members alone.
func TestPostgres_MemberACLChangeReportsOnlyItsMembersToSync(t *testing.T) {
	for name, newFixture := range map[string]func(*testing.T, int) *aclTouchFixture{
		"calendar":     newCalendarACLTouchFixture,
		"address book": newAddressBookACLTouchFixture,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, aclTouchMembers)
			ctx := context.Background()
			const sharee = "/dav/principals/78/"

			ctagBefore, tokenBefore := f.version(t)
			if err := f.s.ACLEntries.SetACL(ctx, f.memberPath(1), []ACLEntry{{PrincipalHref: sharee, IsGrant: true, Privilege: "read"}}); err != nil {
				t.Fatalf("SetACL on a member: %v", err)
			}
			f.checkSyncAfterChange(t, "sharing one member", ctagBefore, tokenBefore, 1)

			for n := 2; n <= 5; n++ {
				if err := f.s.ACLEntries.SetACL(ctx, f.memberPath(n), []ACLEntry{{PrincipalHref: sharee, IsGrant: true, Privilege: "read"}}); err != nil {
					t.Fatalf("SetACL on member %d: %v", n, err)
				}
			}
			ctagBefore, tokenBefore = f.version(t)
			if err := f.s.ACLEntries.RevokePrincipalGrants(ctx, f.collectionPath, sharee, []string{"read"}); err != nil {
				t.Fatalf("RevokePrincipalGrants: %v", err)
			}
			f.checkSyncAfterChange(t, "revoking grants on five members", ctagBefore, tokenBefore, 5)
		})
	}
}

// An ACL change touching many members of a calendar writes the calendar's row
// once rather than once per member: each write within the transaction leaves a
// version of the row that every later read of it steps over.
func TestPostgres_CalendarACLChangeWritesTheCalendarRowOnce(t *testing.T) {
	newCalendarACLTouchFixture(t, aclTouchMembers).checkACLChangesWriteTheCollectionRowOnce(t)
}

// TestPostgres_CalendarACLChangeWritesTheCalendarRowOnce for an address book.
func TestPostgres_AddressBookACLChangeWritesTheBookRowOnce(t *testing.T) {
	newAddressBookACLTouchFixture(t, aclTouchMembers).checkACLChangesWriteTheCollectionRowOnce(t)
}

// checkACLChangesWriteTheCollectionRowOnce counts the updates of the
// collection's row that sharing it, revoking that share, and revoking grants
// held on every member each make, and wants one apiece.
func (f *aclTouchFixture) checkACLChangesWriteTheCollectionRowOnce(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	for _, statement := range []string{
		`CREATE TABLE collection_writes (collection_id BIGINT)`,
		`CREATE FUNCTION count_collection_write() RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO collection_writes VALUES (NEW.id);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql`,
		`CREATE TRIGGER trg_count_collection_write AFTER UPDATE ON ` + f.table + ` FOR EACH ROW EXECUTE FUNCTION count_collection_write()`,
	} {
		if _, err := f.pool.ExecContext(ctx, statement); err != nil {
			t.Fatalf("count %s writes: %v", f.table, err)
		}
	}
	const sharee = "/dav/principals/79/"
	grant := []ACLEntry{{PrincipalHref: sharee, IsGrant: true, Privilege: "read"}}
	for _, change := range []struct {
		name  string
		apply func() error
	}{
		{name: "sharing the collection", apply: func() error { return f.s.ACLEntries.SetACL(ctx, f.collectionPath, grant) }},
		{name: "revoking the collection share", apply: func() error {
			return f.s.ACLEntries.RevokePrincipalGrants(ctx, f.collectionPath, sharee, []string{"read"})
		}},
		{name: "revoking grants on every member", apply: func() error {
			for n := 1; n <= f.members; n++ {
				if err := f.s.ACLEntries.SetACL(ctx, f.memberPath(n), grant); err != nil {
					return err
				}
			}
			if _, err := f.pool.ExecContext(ctx, `DELETE FROM collection_writes`); err != nil {
				return err
			}
			return f.s.ACLEntries.RevokePrincipalGrants(ctx, f.collectionPath, sharee, []string{"read"})
		}},
	} {
		if _, err := f.pool.ExecContext(ctx, `DELETE FROM collection_writes`); err != nil {
			t.Fatal(err)
		}
		if err := change.apply(); err != nil {
			t.Fatalf("%s: %v", change.name, err)
		}
		var writes int
		if err := f.pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM collection_writes WHERE collection_id = $1`, f.id).Scan(&writes); err != nil {
			t.Fatal(err)
		}
		if writes != 1 {
			t.Errorf("%s over %d members wrote the %s row %d times, want once", change.name, f.members, f.table, writes)
		}
	}
}
