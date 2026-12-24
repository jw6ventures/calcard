package store

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// A replaced ACL reads back in the order its entries were given, repeated
// positions included, and an entry it keeps keeps the time it was created.
func TestPostgres_SetACLStoresEntriesInOrderAndKeepsTheirCreation(t *testing.T) {
	pool := newPostgresPool(t)
	s := New(pool)
	const resource = "/dav/principals/7"
	entries := []ACLEntry{
		{PrincipalHref: "/dav/principals/9/", IsGrant: true, Privilege: "write", Position: 0},
		{PrincipalHref: "/dav/principals/9/", IsGrant: true, Privilege: "read", Position: 0},
		{PrincipalHref: `/dav/principals/{"8", NULL}/`, IsGrant: false, Privilege: "read", Position: 1},
	}
	if err := s.ACLEntries.SetACL(t.Context(), resource, entries); err != nil {
		t.Fatal(err)
	}
	first, err := s.ACLEntries.ListByResource(t.Context(), resource)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ACLEntries.SetACL(t.Context(), resource, append(slices.Clone(entries), ACLEntry{PrincipalHref: "DAV:all", IsGrant: true, Privilege: "read", Position: 2})); err != nil {
		t.Fatal(err)
	}
	second, err := s.ACLEntries.ListByResource(t.Context(), resource)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != len(entries)+1 {
		t.Fatalf("ACL has %d entries, want %d", len(second), len(entries)+1)
	}
	for i, want := range entries {
		got := second[i]
		if got.PrincipalHref != want.PrincipalHref || got.IsGrant != want.IsGrant || got.Privilege != want.Privilege || got.Position != want.Position {
			t.Errorf("entry %d = %+v, want %+v", i, got, want)
		}
		if !got.CreatedAt.Equal(first[i].CreatedAt) {
			t.Errorf("entry %d created at %s, want it kept at %s", i, got.CreatedAt, first[i].CreatedAt)
		}
	}
}

// Only a bounded number of shared locks may be rooted at one resource, and
// only the active ones count.
func TestPostgres_LocksOfOneResourceAreBounded(t *testing.T) {
	pool := newPostgresPool(t)
	s := New(pool)
	var userID int64
	if err := pool.QueryRow(`INSERT INTO users (oauth_subject, primary_email) VALUES ('s', 's@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	lock := func(i int) error {
		_, err := s.Locks.Create(t.Context(), Lock{Token: fmt.Sprintf("opaquelocktoken:%d", i), ResourcePath: "/dav/addressbooks/5", UserID: userID,
			LockScope: "shared", LockType: "write", Depth: "0", TimeoutSeconds: 3600})
		return err
	}
	for i := range maxLocksPerResource {
		if err := lock(i); err != nil {
			t.Fatalf("lock %d: %v", i, err)
		}
	}
	if err := lock(maxLocksPerResource); !errors.Is(err, ErrLockLimit) {
		t.Fatalf("lock past the limit = %v, want ErrLockLimit", err)
	}
	if _, err := pool.Exec(`UPDATE locks SET expires_at = NOW() - interval '1 minute' WHERE token = 'opaquelocktoken:0'`); err != nil {
		t.Fatal(err)
	}
	if err := lock(maxLocksPerResource); err != nil {
		t.Errorf("lock once another expired: %v", err)
	}
}

// ListByResourcePrefixes reads the active locks below each prefix, and none at
// a path that merely starts like one.
func TestPostgres_ListLocksByResourcePrefixes(t *testing.T) {
	pool := newPostgresPool(t)
	s := New(pool)
	var userID int64
	if err := pool.QueryRow(`INSERT INTO users (oauth_subject, primary_email) VALUES ('s', 's@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	for i, path := range []string{"/dav/calendars/1/a", "/dav/calendars/12/b", "/dav/calendars/.pending/3/c", "/dav/calendars/.pending/31/d", "/dav/calendars/1"} {
		if _, err := s.Locks.Create(t.Context(), Lock{Token: fmt.Sprintf("opaquelocktoken:%d", i), ResourcePath: path, UserID: userID,
			LockScope: "shared", LockType: "write", Depth: "0", OwnerInfo: "owner", TimeoutSeconds: 3600}); err != nil {
			t.Fatal(err)
		}
	}
	locks, err := s.Locks.ListByResourcePrefixes(t.Context(), []string{"/dav/calendars/.pending/3/", "/dav/calendars/1/"})
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, lock := range locks {
		paths = append(paths, lock.ResourcePath)
		if lock.OwnerInfo != "" {
			t.Errorf("lock at %s carries its owner", lock.ResourcePath)
		}
	}
	if want := []string{"/dav/calendars/1/a", "/dav/calendars/.pending/3/c"}; !slices.Equal(paths, want) {
		t.Errorf("locks at %v, want %v", paths, want)
	}
	if locks, err := s.Locks.ListByResourcePrefixes(t.Context(), nil); err != nil || len(locks) != 0 {
		t.Errorf("no prefixes = %v, %v; want none", locks, err)
	}
}

// The v1.3.0 upgrade brings stored state within what a write now stores: a
// lock keeps its token but not an owner past the limit, and an ACL keeps the
// first of the entries that repeat, which is the one that decided. Applying
// the file again changes nothing.
func TestPostgres_V130MigrationBoundsStoredLocksAndACLs(t *testing.T) {
	pool := newV119ReleasePool(t)
	applyV120Migration(t, pool)
	var userID int64
	if err := pool.QueryRow(`INSERT INTO users (oauth_subject, primary_email) VALUES ('s', 's@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	owners := map[string]string{"kept": strings.Repeat("a", 2048), "blanked": strings.Repeat("a", 2049)}
	for token, owner := range owners {
		if _, err := pool.Exec(`INSERT INTO locks (token, resource_path, user_id, lock_scope, lock_type, depth, owner_info, timeout_seconds, expires_at)
VALUES ($1, '/dav/calendars/1/' || $1, $2, 'exclusive', 'write', '0', $3, 3600, $4)`, token, userID, owner, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	for _, entry := range []struct {
		path      string
		grant     bool
		privilege string
		order     int
	}{
		{"/dav/calendars/1", true, "read", 0},
		{"/dav/calendars/1", true, "read", 0},
		{"/dav/calendars/1", false, "read", 1},
		{"/dav/calendars/1", true, "read", 2},
		{"/dav/calendars/1", true, "write", 2},
		{"/dav/calendars/2", true, "read", 0},
	} {
		if _, err := pool.Exec(`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order) VALUES ($1, '/dav/principals/9/', $2, $3, $4)`,
			entry.path, entry.grant, entry.privilege, entry.order); err != nil {
			t.Fatal(err)
		}
	}

	for range 2 {
		applyV130Migration(t, pool)
		for token, want := range map[string]string{"kept": owners["kept"], "blanked": ""} {
			var owner sql.NullString
			if err := pool.QueryRow(`SELECT owner_info FROM locks WHERE token = $1`, token).Scan(&owner); err != nil || owner.String != want {
				t.Errorf("%s owner is %d octets, %v; want %d", token, len(owner.String), err, len(want))
			}
		}
		rows, err := pool.Query(`SELECT resource_path || ' ' || is_grant || ' ' || privilege || ' ' || ace_order FROM acl_entries ORDER BY resource_path, ace_order, id`)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var entry string
			if err := rows.Scan(&entry); err != nil {
				t.Fatal(err)
			}
			got = append(got, entry)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		want := []string{"/dav/calendars/1 true read 0", "/dav/calendars/1 false read 1", "/dav/calendars/1 true write 2", "/dav/calendars/2 true read 0"}
		if !slices.Equal(got, want) {
			t.Errorf("entries = %v, want %v", got, want)
		}
	}
}

// A capped read of ACLs returns whole ACLs in the order of the resources asked
// for, and always the first however large.
func TestPostgres_ListByLeadingResourcesStopsAtTheEntryCap(t *testing.T) {
	s := New(newPostgresPool(t))
	sizes := map[string]int{"/dav/calendars/1/b": 3, "/dav/calendars/1/a": 2, "/dav/calendars/1/c": 4}
	for resourcePath, n := range sizes {
		entries := make([]ACLEntry, n)
		for i := range entries {
			entries[i] = ACLEntry{ResourcePath: resourcePath, PrincipalHref: fmt.Sprintf("/dav/principals/%d/", n-i), IsGrant: true, Privilege: "read", Position: i}
		}
		if err := s.ACLEntries.SetACL(t.Context(), resourcePath, entries); err != nil {
			t.Fatal(err)
		}
	}
	paths := []string{"/dav/calendars/1/none", "/dav/calendars/1/b", "/dav/calendars/1/a", "/dav/calendars/1/c"}
	for _, tc := range []struct {
		paths            []string
		max, read, total int
	}{
		{nil, 5, 0, 0},
		{paths, 9, 4, 9},
		{paths, 8, 3, 5},
		{paths, 5, 3, 5},
		{paths, 4, 2, 3},
		{paths, 2, 1, 0},
		{paths[1:], 2, 1, 3},
	} {
		got, err := s.ACLEntries.ListByLeadingResources(t.Context(), tc.paths, tc.max)
		if err != nil {
			t.Fatal(err)
		}
		if got.Read != tc.read || len(got.Entries) != tc.total {
			t.Errorf("%v at most %d entries: read %d resources and %d entries, want %d and %d", tc.paths, tc.max, got.Read, len(got.Entries), tc.read, tc.total)
			continue
		}
		var want []string
		for _, resourcePath := range tc.paths[:tc.read] {
			for i := range sizes[resourcePath] {
				want = append(want, fmt.Sprintf("%s %d", resourcePath, i))
			}
		}
		for i, entry := range got.Entries {
			if at := fmt.Sprintf("%s %d", entry.ResourcePath, entry.Position); at != want[i] {
				t.Errorf("%v at most %d entries: entry %d is %s, want %s", tc.paths, tc.max, i, at, want[i])
			}
		}
	}
}
