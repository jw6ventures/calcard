package store

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// BenchmarkContactsListForBookPaginated measures the owner's contact list
// page, the fifth page of fifty in display-name order, as the book grows
// beside twenty books of 500 contacts.
func BenchmarkContactsListForBookPaginated(b *testing.B) {
	ctx := context.Background()
	for _, contacts := range []int{500, 5000, 20000} {
		pool := pgtest.Open(b, "calcard_bench_contact_page", pgtest.RepoPath(b, "db.sql"), 0)
		var bookID int64
		if err := pool.QueryRowContext(ctx, `
WITH owner AS (INSERT INTO users (oauth_subject, primary_email) VALUES ('pages', 'pages@example.test') RETURNING id)
INSERT INTO address_books (user_id, name) SELECT owner.id, 'Book ' || g FROM owner, generate_series(1, 21) g RETURNING id`).Scan(&bookID); err != nil {
			b.Fatalf("seed address books: %v", err)
		}
		if _, err := pool.ExecContext(ctx, fmt.Sprintf(`
ALTER TABLE contacts DISABLE TRIGGER USER;
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email)
SELECT b.id, 'c-' || n, 'c-' || n, 'BEGIN:VCARD' || chr(13) || chr(10) || repeat('NOTE:filler' || chr(13) || chr(10), 8) || 'END:VCARD', 'etag-' || n,
       CASE WHEN n %% 40 = 0 THEN NULL ELSE initcap(md5(n::text)) END, 'c' || n || '@example.test'
FROM address_books b, generate_series(1, CASE WHEN b.id = %d THEN %d ELSE 500 END) n;
ALTER TABLE contacts ENABLE TRIGGER USER;
ANALYZE`, bookID, contacts)); err != nil {
			b.Fatalf("seed contacts: %v", err)
		}
		s := New(pool)
		b.Run(fmt.Sprintf("contacts=%d", contacts), func(b *testing.B) {
			var listed int
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				page, err := s.Contacts.ListForBookPaginated(ctx, bookID, 50, 200)
				if err != nil {
					b.Fatalf("ListForBookPaginated: %v", err)
				}
				listed = len(page.Items)
			}
			b.StopTimer()
			b.ReportMetric(float64(listed), "contacts/op")
		})
	}
}

// BenchmarkCalendarTreeState measures removing and rebinding the DAV state of
// one calendar, 2 dead properties on it and each of its 50 members, as a
// collection DELETE and MOVE do, as the installation's dead-property table
// grows. It reports the dead-property rows the statements read sequentially.
func BenchmarkCalendarTreeState(b *testing.B) {
	ctx := context.Background()
	for _, collections := range []int{200, 2000} {
		pool := pgtest.Open(b, "calcard_bench_tree_state", pgtest.RepoPath(b, "db.sql"), 0)
		if _, err := pool.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT '/dav/calendars/' || c || CASE WHEN m = 0 THEN '' ELSE '/member-' || m || '.ics' END, 'urn:bench', 'p' || p, 'value'
FROM generate_series(1, %d) c, generate_series(0, 50) m, generate_series(1, 2) p;
ANALYZE dav_dead_properties`, collections)); err != nil {
			b.Fatalf("seed dead properties: %v", err)
		}
		root := fmt.Sprintf("/dav/calendars/%d", collections/2)
		for name, apply := range map[string]func(*sql.Tx) error{
			"delete": func(tx *sql.Tx) error { return deleteCalendarTreeStateTx(ctx, tx, root, false) },
			"move": func(tx *sql.Tx) error {
				return moveCalendarTreeStateTx(ctx, tx, root, "/dav/calendars/999999")
			},
		} {
			b.Run(fmt.Sprintf("%s/rows=%d", name, collections*102), func(b *testing.B) {
				var seqRead int64
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					tx, err := pool.BeginTx(ctx, nil)
					if err != nil {
						b.Fatal(err)
					}
					// The view adds this transaction's reads to those the
					// backend has not yet reported, so only the difference
					// across the statements is theirs.
					readBefore := deadPropertySeqReads(b, tx)
					if err := apply(tx); err != nil {
						b.Fatal(err)
					}
					seqRead += deadPropertySeqReads(b, tx) - readBefore
					if err := tx.Rollback(); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(seqRead)/float64(b.N), "seq_rows_read/op")
			})
		}
	}
}

func deadPropertySeqReads(b *testing.B, tx *sql.Tx) int64 {
	b.Helper()
	var read int64
	if err := tx.QueryRowContext(context.Background(), `SELECT COALESCE(seq_tup_read, 0) FROM pg_stat_xact_user_tables WHERE relid = 'dav_dead_properties'::regclass`).Scan(&read); err != nil {
		b.Fatal(err)
	}
	return read
}
