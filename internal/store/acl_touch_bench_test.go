package store

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"testing"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// BenchmarkSetCollectionACL measures sharing a calendar or an address book: a
// change to the collection's ACL touches every member so sync clients re-read
// it. It reports how far each change moved the collection's CTag, which counts
// the writes of the collection's row the change made.
func BenchmarkSetCollectionACL(b *testing.B) {
	ctx := context.Background()
	for _, kind := range []struct {
		name, table, path string
		seed              func(ctx context.Context, pool *sql.DB, userID int64, members int) (int64, error)
	}{
		{name: "calendar", table: "calendars", path: "/dav/calendars/", seed: seedACLBenchCalendar},
		{name: "addressbook", table: "address_books", path: "/dav/addressbooks/", seed: seedACLBenchAddressBook},
	} {
		for _, members := range []int{100, 1000, 4000} {
			pool := pgtest.Open(b, "calcard_bench_acl", pgtest.RepoPath(b, "db.sql"), 0)
			s := New(pool)
			var userID int64
			if err := pool.QueryRowContext(ctx, `INSERT INTO users (oauth_subject, primary_email) VALUES ('acl-bench', 'acl-bench@example.test') RETURNING id`).Scan(&userID); err != nil {
				b.Fatalf("seed user: %v", err)
			}
			collectionID, err := kind.seed(ctx, pool, userID, members)
			if err != nil {
				b.Fatalf("seed %s: %v", kind.name, err)
			}
			collectionPath := kind.path + strconv.FormatInt(collectionID, 10)
			ctag := func(b *testing.B) int64 {
				var value int64
				if err := pool.QueryRowContext(ctx, `SELECT ctag FROM `+kind.table+` WHERE id = $1`, collectionID).Scan(&value); err != nil {
					b.Fatalf("read ctag: %v", err)
				}
				return value
			}

			b.Run(fmt.Sprintf("%s/members=%d", kind.name, members), func(b *testing.B) {
				grants := [][]ACLEntry{
					{{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"}},
					{{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write"}},
				}
				before := ctag(b)
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if err := s.ACLEntries.SetACL(ctx, collectionPath, grants[i%len(grants)]); err != nil {
						b.Fatalf("SetACL: %v", err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(ctag(b)-before)/float64(b.N), "ctag_moves/op")
			})
		}
	}
}

func seedACLBenchCalendar(ctx context.Context, pool *sql.DB, userID int64, members int) (int64, error) {
	var calendarID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO calendars (user_id, name) VALUES ($1, 'Shared') RETURNING id`, userID).Scan(&calendarID); err != nil {
		return 0, err
	}
	return calendarID, seedACLTouchEvents(ctx, pool, calendarID, members)
}

// seedACLBenchAddressBook inserts the members with the contacts triggers off,
// so seeding a large book stays linear, and then moves the book's CTag and
// sync token past every member as the triggers would have.
func seedACLBenchAddressBook(ctx context.Context, pool *sql.DB, userID int64, members int) (int64, error) {
	var bookID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO address_books (user_id, name) VALUES ($1, 'Shared') RETURNING id`, userID).Scan(&bookID); err != nil {
		return 0, err
	}
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{query: `ALTER TABLE contacts DISABLE TRIGGER USER`},
		{query: `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag)
SELECT $1, 'card-' || n, 'card-' || n, 'BEGIN:VCARD' || chr(13) || chr(10) || 'VERSION:3.0' || chr(13) || chr(10) || 'UID:card-' || n || chr(13) || chr(10) || 'FN:Card ' || n || chr(13) || chr(10) || 'END:VCARD' || chr(13) || chr(10), 'etag-' || n
FROM generate_series(1, $2) AS n`, args: []any{bookID, members}},
		{query: `ALTER TABLE contacts ENABLE TRIGGER USER`},
		{query: `UPDATE address_books SET ctag = ctag + $2 WHERE id = $1`, args: []any{bookID, members}},
	} {
		if _, err := pool.ExecContext(ctx, statement.query, statement.args...); err != nil {
			return 0, err
		}
	}
	return bookID, nil
}
