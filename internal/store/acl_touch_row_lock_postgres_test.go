package store

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"
)

// aclTouchLockFixture is a collection whose members an ACL change stamps,
// with a gate that stops the change right after it has stamped one of them:
// gatedUID's AFTER UPDATE trigger waits for acl_touch_gate's row, which
// holdGate keeps locked. The collection's ID and name are unique to the run,
// since the advisory locks ACL changes take are shared by every test schema of
// the database.
type aclTouchLockFixture struct {
	s              *Store
	pool           *sql.DB
	table          string
	id             int64
	collectionPath string
	memberPath     string
}

const aclTouchGatedUID = "gated"

func newCalendarACLTouchLockFixture(t *testing.T) *aclTouchLockFixture {
	t.Helper()
	f := newACLTouchLockFixture(t, "calendars", "/dav/calendars/")
	if _, err := f.pool.ExecContext(context.Background(), `
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag)
VALUES ($1, $2, $2 || '.ics', $3, 'etag-gated'), ($1, 'other', 'other.ics', $4, 'etag-other')`,
		f.id, aclTouchGatedUID, postgresCalendarObject(aclTouchGatedUID, "gated"), postgresCalendarObject("other", "other")); err != nil {
		t.Fatalf("seed events: %v", err)
	}
	f.memberPath = f.collectionPath + "/" + aclTouchGatedUID + ".ics"
	f.installGate(t, "events")
	return f
}

func newAddressBookACLTouchLockFixture(t *testing.T) *aclTouchLockFixture {
	t.Helper()
	f := newACLTouchLockFixture(t, "address_books", "/dav/addressbooks/")
	f.insertContacts(t, aclTouchGatedUID, aclTouchGatedUID, "other", "other")
	f.memberPath = f.collectionPath + "/" + aclTouchGatedUID
	f.installGate(t, "contacts")
	return f
}

func newACLTouchLockFixture(t *testing.T, table, prefix string) *aclTouchLockFixture {
	t.Helper()
	pool := newPostgresPool(t)
	userID := seedACLTouchUser(t, pool)
	id := time.Now().UnixNano()
	if _, err := pool.ExecContext(context.Background(), `INSERT INTO `+table+` (id, user_id, name) VALUES ($1, $2, $3)`,
		id, userID, fmt.Sprintf("acl-touch-lock-%d", id)); err != nil {
		t.Fatalf("seed %s: %v", table, err)
	}
	return &aclTouchLockFixture{s: New(pool), pool: pool, table: table, id: id, collectionPath: prefix + strconv.FormatInt(id, 10)}
}

// insertContacts stores contacts of the address book as uid, resource name
// pairs, under any name, as an earlier release could have stored them.
func (f *aclTouchLockFixture) insertContacts(t *testing.T, uidsAndNames ...string) {
	t.Helper()
	for i := 0; i < len(uidsAndNames); i += 2 {
		uid, name := uidsAndNames[i], uidsAndNames[i+1]
		if _, err := f.pool.ExecContext(context.Background(), `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag) VALUES ($1, $2, $3, $4, $5)`,
			f.id, uid, name, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:"+uid+"\r\nFN:"+uid+"\r\nEND:VCARD\r\n", "etag-"+uid); err != nil {
			t.Fatalf("seed contact %s: %v", name, err)
		}
	}
}

func (f *aclTouchLockFixture) installGate(t *testing.T, memberTable string) {
	t.Helper()
	for _, statement := range []string{
		`CREATE TABLE acl_touch_gate (id INT PRIMARY KEY)`,
		`INSERT INTO acl_touch_gate VALUES (1)`,
		`CREATE FUNCTION wait_at_acl_touch_gate() RETURNS TRIGGER AS $$
BEGIN
    PERFORM 1 FROM acl_touch_gate FOR SHARE;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql`,
		`CREATE TRIGGER trg_acl_touch_gate AFTER UPDATE ON ` + memberTable + ` FOR EACH ROW
WHEN (NEW.uid = ` + pq.QuoteLiteral(aclTouchGatedUID) + `) EXECUTE FUNCTION wait_at_acl_touch_gate()`,
	} {
		if _, err := f.pool.ExecContext(context.Background(), statement); err != nil {
			t.Fatalf("install the ACL touch gate: %v", err)
		}
	}
}

// holdGate locks the gate, so an ACL change that stamps the gated member waits
// once it has stamped it, until the returned transaction ends.
func (f *aclTouchLockFixture) holdGate(t *testing.T) *sql.Tx {
	t.Helper()
	gate, err := f.pool.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin gate: %v", err)
	}
	if _, err := gate.ExecContext(context.Background(), `SELECT 1 FROM acl_touch_gate FOR UPDATE`); err != nil {
		gate.Rollback()
		t.Fatalf("hold gate: %v", err)
	}
	return gate
}

func (f *aclTouchLockFixture) token(t *testing.T) time.Time {
	t.Helper()
	var token time.Time
	if err := f.pool.QueryRowContext(context.Background(), `SELECT updated_at FROM `+f.table+` WHERE id = $1`, f.id).Scan(&token); err != nil {
		t.Fatalf("read the sync token: %v", err)
	}
	return token
}

func (f *aclTouchLockFixture) contactsReportedSince(t *testing.T, token time.Time) map[string]bool {
	t.Helper()
	page, err := f.s.Contacts.ListChangesAfter(context.Background(), f.id, SyncCursorAt(token), false, 100)
	if err != nil {
		t.Fatalf("list contact changes since %s: %v", token.Format(time.RFC3339Nano), err)
	}
	reported := make(map[string]bool, len(page.Members))
	for _, contact := range page.Members {
		reported[contact.UID] = true
	}
	return reported
}

// An ACL change stamps the members it touches while it holds its collection's
// row, as every member write does (lockCollectionRowsTx): no other write can
// move the collection's sync token between a stamp and the change's commit, so
// no token handed out before the change commits is later than its stamps.
func TestPostgres_ACLChangeHoldsTheCollectionRowWhileStampingMembers(t *testing.T) {
	grant := []ACLEntry{{PrincipalHref: "/dav/principals/80/", IsGrant: true, Privilege: "read"}}
	for _, kind := range []struct {
		name       string
		newFixture func(*testing.T) *aclTouchLockFixture
	}{
		{name: "calendar", newFixture: newCalendarACLTouchLockFixture},
		{name: "address book", newFixture: newAddressBookACLTouchLockFixture},
	} {
		for _, target := range []struct {
			name string
			path func(*aclTouchLockFixture) string
		}{
			{name: "collection ACL", path: func(f *aclTouchLockFixture) string { return f.collectionPath }},
			{name: "member ACL", path: func(f *aclTouchLockFixture) string { return f.memberPath }},
		} {
			t.Run(kind.name+"/"+target.name, func(t *testing.T) {
				ctx := context.Background()
				f := kind.newFixture(t)
				gate := f.holdGate(t)
				defer gate.Rollback()

				changed := make(chan error, 1)
				go func() { changed <- f.s.ACLEntries.SetACL(ctx, target.path(f), grant) }()
				waitUntilBlockedBy(t, f.s, gate, changed)

				_, probe := f.pool.ExecContext(ctx, `SELECT 1 FROM `+f.table+` WHERE id = $1 FOR NO KEY UPDATE NOWAIT`, f.id)
				if err := gate.Rollback(); err != nil {
					t.Fatalf("release gate: %v", err)
				}
				if err := <-changed; err != nil {
					t.Fatalf("SetACL(%s): %v", target.path(f), err)
				}
				if probe == nil {
					t.Fatalf("another session locked the %s row while the ACL change on %s had stamped a member and not yet committed; want the change to hold it", f.table, target.path(f))
				}
				if !isPostgresLockTimeout(probe) {
					t.Fatalf("probe of the %s row = %v, want lock_not_available", f.table, probe)
				}
			})
		}
	}
}

// Members an earlier release stored under a name holding a slash keep that
// name, and their ACL paths nest one level deeper than a member's: an ACL
// change on one holds the book's path only shared, so ACL changes on two of
// them, under different first segments, run at once. The one that stamped
// its member first must still commit first, or a client syncing between the
// two commits takes a token past that member's stamp and is never told of it.
func TestPostgres_ConcurrentACLChangesOnLegacySlashMembersAreReportedToSync(t *testing.T) {
	ctx := context.Background()
	f := newACLTouchLockFixture(t, "address_books", "/dav/addressbooks/")
	f.insertContacts(t, aclTouchGatedUID, "team/alice", "bob", "staff/bob")
	f.installGate(t, "contacts")
	grant := func(entries []ACLEntry) ([]ACLEntry, error) {
		return []ACLEntry{{PrincipalHref: "/dav/principals/81/", IsGrant: true, Privilege: "read"}}, nil
	}
	tokenBefore := f.token(t)

	gate := f.holdGate(t)
	defer gate.Rollback()
	first := make(chan error, 1)
	go func() { first <- f.s.UpdateACLAndState(ctx, f.collectionPath+"/team/alice", nil, grant) }()
	waitUntilBlockedBy(t, f.s, gate, first)
	var gatePID, firstPID int
	if err := gate.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&gatePID); err != nil {
		t.Fatalf("read gate backend: %v", err)
	}
	if err := f.pool.QueryRowContext(ctx, `SELECT pid FROM pg_stat_activity
WHERE application_name = current_setting('application_name') AND $1 = ANY(pg_blocking_pids(pid))`, gatePID).Scan(&firstPID); err != nil {
		t.Fatalf("find the stalled ACL change's backend: %v", err)
	}

	second := make(chan error, 1)
	go func() { second <- f.s.UpdateACLAndState(ctx, f.collectionPath+"/staff/bob", nil, grant) }()
	deadline := time.Now().Add(30 * time.Second)
	for {
		select {
		case err := <-second:
			if err != nil {
				t.Fatalf("second ACL change: %v", err)
			}
			token := f.token(t)
			if err := gate.Rollback(); err != nil {
				t.Fatalf("release gate: %v", err)
			}
			if err := <-first; err != nil {
				t.Fatalf("first ACL change: %v", err)
			}
			if !f.contactsReportedSince(t, token)[aclTouchGatedUID] {
				t.Fatalf("the ACL change on team/alice committed after sync token %s was handed out and is not reported since it: its member was stamped before the token", token.Format(time.RFC3339Nano))
			}
			return
		default:
		}
		var waiting bool
		if err := f.pool.QueryRowContext(ctx, blockedByQuery, firstPID).Scan(&waiting); err != nil {
			t.Fatalf("read lock waits: %v", err)
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the second ACL change neither finished nor waited for the first")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := gate.Rollback(); err != nil {
		t.Fatalf("release gate: %v", err)
	}
	if err := <-first; err != nil {
		t.Fatalf("first ACL change: %v", err)
	}
	if err := <-second; err != nil {
		t.Fatalf("second ACL change: %v", err)
	}
	if reported := f.contactsReportedSince(t, tokenBefore); !reported[aclTouchGatedUID] || !reported["bob"] {
		t.Fatalf("changes since the token before both ACL changes = %v, want both members", reported)
	}
	if reported := f.contactsReportedSince(t, f.token(t)); len(reported) != 0 {
		t.Fatalf("changes since the token after both ACL changes = %v, want none", reported)
	}
}

// An ACL can be stored at a path whose collection is gone or never existed.
// Changing it stamps no member and moves no CTag, and is no failure.
func TestPostgres_ACLChangeOnAMissingCollectionTouchesNothing(t *testing.T) {
	ctx := context.Background()
	s := newPostgresStore(t)
	const sharee = "/dav/principals/82/"
	grant := []ACLEntry{{PrincipalHref: sharee, IsGrant: true, Privilege: "read"}}
	missing := strconv.FormatInt(time.Now().UnixNano(), 10)
	for _, collectionPath := range []string{"/dav/calendars/" + missing, "/dav/addressbooks/" + missing} {
		memberPath := collectionPath + "/member"
		for _, resourcePath := range []string{collectionPath, memberPath} {
			if err := s.ACLEntries.SetACL(ctx, resourcePath, grant); err != nil {
				t.Fatalf("SetACL(%s) = %v, want success", resourcePath, err)
			}
			entries, err := s.ACLEntries.ListByResource(ctx, resourcePath)
			if err != nil || len(entries) != 1 {
				t.Fatalf("ACL at %s = %v, %v; want the grant stored", resourcePath, entries, err)
			}
		}
		if err := s.ACLEntries.RevokePrincipalGrants(ctx, collectionPath, sharee, []string{"read"}); err != nil {
			t.Fatalf("RevokePrincipalGrants(%s) = %v, want success", collectionPath, err)
		}
		for _, resourcePath := range []string{collectionPath, memberPath} {
			entries, err := s.ACLEntries.ListByResource(ctx, resourcePath)
			if err != nil || len(entries) != 0 {
				t.Fatalf("ACL at %s after the revocation = %v, %v; want none", resourcePath, entries, err)
			}
		}
	}
}
