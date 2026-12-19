package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

var accessibleListingBenchTenants = []int{100, 1000, 5000}

// seedAccessibleListingTenants fills a fresh schema with one user the listings
// are read for and tenants other users, each owning two calendars of five
// events and one address book of five contacts and sharing one calendar and
// the address book with the next tenant. The reader owns the same and is shared
// a handful of collections and members, so the rows each listing returns are
// the same at every tenant count.
func seedAccessibleListingTenants(b *testing.B, tenants int) (pool *sql.DB, readerID int64) {
	b.Helper()
	ctx := context.Background()
	pool = pgtest.Open(b, "calcard_bench_listing", pgtest.RepoPath(b, "db.sql"), 0)
	statements := []string{
		`ALTER TABLE events DISABLE TRIGGER USER`,
		`ALTER TABLE contacts DISABLE TRIGGER USER`,
		`INSERT INTO users (oauth_subject, primary_email)
		 SELECT 'tenant-' || g, 'tenant-' || g || '@example.test' FROM generate_series(0, $1::int) g`,
		`INSERT INTO calendars (user_id, name)
		 SELECT u.id, 'Calendar ' || k FROM users u, generate_series(1, 2) k`,
		`INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, last_modified)
		 SELECT c.id, 'ev-' || c.id || '-' || k, 'ev-' || k || '.ics', 'BEGIN:VCALENDAR' || chr(13) || chr(10) || 'END:VCALENDAR', 'etag-' || k, 'Event ' || k,
		        TIMESTAMPTZ '2026-01-01T00:00:00Z' + ((c.id * 7 + k) % 1000) * INTERVAL '1 minute'
		 FROM calendars c, generate_series(1, 5) k`,
		`INSERT INTO address_books (user_id, name) SELECT u.id, 'contacts' FROM users u`,
		`INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name)
		 SELECT b.id, 'ct-' || b.id || '-' || k, 'ct-' || k || '.vcf', 'BEGIN:VCARD' || chr(13) || chr(10) || 'END:VCARD', 'etag-' || k, 'Contact ' || k
		 FROM address_books b, generate_series(1, 5) k`,
		`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		 SELECT '/dav/calendars/' || c.id, '/dav/principals/' || (c.user_id + 1) || '/', TRUE, 'read'
		 FROM calendars c WHERE c.name = 'Calendar 1'`,
		`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		 SELECT '/dav/addressbooks/' || b.id, '/dav/principals/' || (b.user_id + 1) || '/', TRUE, 'read'
		 FROM address_books b`,
		`ALTER TABLE events ENABLE TRIGGER USER`,
		`ALTER TABLE contacts ENABLE TRIGGER USER`,
	}
	for _, statement := range statements {
		var args []any
		if strings.Contains(statement, "$1") {
			args = []any{tenants}
		}
		if _, err := pool.ExecContext(ctx, statement, args...); err != nil {
			b.Fatalf("seed tenants: %v\n%s", err, statement)
		}
	}
	if err := pool.QueryRowContext(ctx, `SELECT id FROM users WHERE oauth_subject = 'tenant-0'`).Scan(&readerID); err != nil {
		b.Fatalf("read the reader: %v", err)
	}
	reader := fmt.Sprintf("/dav/principals/%d/", readerID)
	shares := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		  SELECT '/dav/calendars/' || c.id, $1, TRUE, 'write' FROM calendars c JOIN users u ON u.id = c.user_id
		  WHERE u.oauth_subject IN ('tenant-2', 'tenant-3') AND c.name = 'Calendar 2'`, []any{reader}},
		{`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		  SELECT '/dav/calendars/' || c.id, 'DAV:authenticated', TRUE, 'read-free-busy' FROM calendars c JOIN users u ON u.id = c.user_id
		  WHERE u.oauth_subject = 'tenant-4' AND c.name = 'Calendar 2'`, nil},
		{`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		  SELECT e.object_acl_path, $1, TRUE, 'read' FROM events e JOIN calendars c ON c.id = e.calendar_id JOIN users u ON u.id = c.user_id
		  WHERE u.oauth_subject IN ('tenant-5', 'tenant-6') AND c.name = 'Calendar 2' AND e.resource_name = 'ev-1.ics'`, []any{reader}},
		{`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order)
		  SELECT e.object_acl_path, $1, FALSE, 'read', 0 FROM events e JOIN calendars c ON c.id = e.calendar_id JOIN users u ON u.id = c.user_id
		  WHERE u.oauth_subject = 'tenant-2' AND c.name = 'Calendar 2' AND e.resource_name = 'ev-2.ics'`, []any{reader}},
		{`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		  SELECT ct.object_acl_path, $1, TRUE, 'read' FROM contacts ct JOIN address_books b ON b.id = ct.address_book_id JOIN users u ON u.id = b.user_id
		  WHERE u.oauth_subject = 'tenant-7' AND ct.resource_name = 'ct-1.vcf'`, []any{reader}},
	}
	for _, share := range shares {
		if _, err := pool.ExecContext(ctx, share.query, share.args...); err != nil {
			b.Fatalf("seed the reader's shares: %v\n%s", err, share.query)
		}
	}
	if _, err := pool.ExecContext(ctx, `ANALYZE`); err != nil {
		b.Fatalf("analyze: %v", err)
	}
	return pool, readerID
}

// BenchmarkCalendarsListAccessible measures the calendar-home listing of a
// user who owns two calendars and is shared a handful as the number of other
// tenants grows: what the user can reach is the same at every size.
func BenchmarkCalendarsListAccessible(b *testing.B) {
	ctx := context.Background()
	for _, tenants := range accessibleListingBenchTenants {
		pool, readerID := seedAccessibleListingTenants(b, tenants)
		s := New(pool)
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			var listed int
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				calendars, err := s.Calendars.ListAccessible(ctx, readerID)
				if err != nil {
					b.Fatalf("ListAccessible: %v", err)
				}
				listed = len(calendars)
			}
			b.StopTimer()
			b.ReportMetric(float64(listed), "calendars/op")
		})
	}
}

// BenchmarkEventsListRecentByUser measures the dashboard's recent-events read,
// at the dashboard's first fetch limit, as the number of other tenants grows.
func BenchmarkEventsListRecentByUser(b *testing.B) {
	ctx := context.Background()
	for _, tenants := range accessibleListingBenchTenants {
		pool, readerID := seedAccessibleListingTenants(b, tenants)
		s := New(pool)
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			var listed int
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				events, err := s.Events.ListRecentByUser(ctx, readerID, 25)
				if err != nil {
					b.Fatalf("ListRecentByUser: %v", err)
				}
				listed = len(events)
			}
			b.StopTimer()
			b.ReportMetric(float64(listed), "events/op")
		})
	}
}

// BenchmarkAddressBooksListAccessible measures the address-book-home listing
// as the number of other tenants grows.
func BenchmarkAddressBooksListAccessible(b *testing.B) {
	ctx := context.Background()
	for _, tenants := range accessibleListingBenchTenants {
		pool, readerID := seedAccessibleListingTenants(b, tenants)
		s := New(pool)
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			var listed int
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				books, err := s.AddressBooks.ListAccessible(ctx, readerID)
				if err != nil {
					b.Fatalf("ListAccessible: %v", err)
				}
				listed = len(books)
			}
			b.StopTimer()
			b.ReportMetric(float64(listed), "address_books/op")
		})
	}
}
