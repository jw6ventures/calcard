package dav

import (
	"database/sql"
	"fmt"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
	"github.com/lib/pq"
)

// BenchmarkPropfindMemberBodyReads is the owner's PROPFIND Depth: 0 of a
// member of about 256 KiB for its entity tag and content type, an event and a
// contact, against PostgreSQL. row-bytes/op is what PostgreSQL returned to
// the server: the answer sends no body, so none needs to be read.
func BenchmarkPropfindMemberBodyReads(b *testing.B) {
	body := propfindSelectorBody(`<D:getetag/><D:getcontenttype/>`)
	b.Run("calendar", func(b *testing.B) {
		benchmarkOwnerMemberPropfind(b, 256<<10, body)
	})
	b.Run("contact", func(b *testing.B) {
		bench := newOwnerCalendarWriteBench(b)
		book, err := bench.database.AddressBooks.Create(b.Context(), store.AddressBook{UserID: bench.owner.ID, Name: "Bench"})
		if err != nil {
			b.Fatalf("create address book: %v", err)
		}
		raw := vCardWithInlinePhoto("large", 256<<10)
		if _, err := bench.database.Contacts.Upsert(b.Context(), store.Contact{AddressBookID: book.ID, UID: "large", ResourceName: "large", RawVCard: raw, ETag: "e-large"}); err != nil {
			b.Fatalf("create contact: %v", err)
		}
		target := fmt.Sprintf("/dav/addressbooks/%d/large.vcf", book.ID)
		if rr := serveDirectAs(bench.h, bench.owner, "PROPFIND", target, "0", body); rr.Code != http.StatusMultiStatus {
			b.Fatalf("PROPFIND status = %d, want 207: %s", rr.Code, rr.Body.String())
		}
		bench.reset()
		b.ReportAllocs()
		for b.Loop() {
			serveDirectAs(bench.h, bench.owner, "PROPFIND", target, "0", body)
		}
		bench.report(b, b.N)
	})
}

// BenchmarkPropfindBirthdayMember is the owner's PROPFIND of one generated
// birthday member, at Depth: 0 and Depth: 1, for a user holding 1,000
// birthdays under the default listing budget and with it off, reporting the
// contact rows each PROPFIND reads and how often it lists the birthday set.
func BenchmarkPropfindBirthdayMember(b *testing.B) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	const contacts = 1000
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{5: {ID: 5, UserID: 1, Name: "Contacts"}}}
	set := make(map[string]*store.Contact, contacts)
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := range contacts {
		uid := fmt.Sprintf("contact-%05d", i)
		name := fmt.Sprintf("Contact %05d", i)
		birthday := time.Date(1950+i%60, time.Month(1+i%12), 1+i%28, 0, 0, 0, 0, time.UTC)
		set["5:"+uid] = &store.Contact{ID: int64(i + 1), AddressBookID: 5, UID: uid, ResourceName: uid, DisplayName: &name, Birthday: &birthday, LastModified: modified}
	}
	href := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, fmt.Sprintf("contact-%05d", contacts/2)))
	body := propfindSelectorBody(`<D:getetag/><D:getcontenttype/>`)
	user := &store.User{ID: 1}
	for _, budget := range []struct {
		name string
		cfg  *config.Config
	}{
		{name: "budget=default", cfg: &config.Config{}},
		{name: "budget=off", cfg: unlimited},
	} {
		for _, depth := range []string{"0", "1"} {
			b.Run(fmt.Sprintf("%s/Depth:%s", budget.name, depth), func(b *testing.B) {
				h, counting := birthdayGetServer(budget.cfg, books, set)
				serveDirectAs(h, user, "PROPFIND", href, depth, body)
				counting.resetCounts()
				b.ReportAllocs()
				for b.Loop() {
					serveDirectAs(h, user, "PROPFIND", href, depth, body)
				}
				b.ReportMetric(float64(counting.rowsRead)/float64(b.N), "rows/op")
				b.ReportMetric(float64(counting.listings)/float64(b.N), "listings/op")
			})
		}
	}
}

// BenchmarkPropfindBirthdayMemberStoreRoundTrips is
// BenchmarkPropfindBirthdayMember against PostgreSQL: the statements one
// PROPFIND of a birthday member sends and the octets PostgreSQL returns, at
// Depth: 0 and Depth: 1, for a user holding 1,000 birthdays.
func BenchmarkPropfindBirthdayMemberStoreRoundTrips(b *testing.B) {
	const contacts = 1000
	connector, err := pq.NewConnector(pgtest.Schema(b, "calcard_dav_bench"))
	if err != nil {
		b.Fatalf("open PostgreSQL schema: %v", err)
	}
	queries := &davQueryCounter{}
	rowBytes := &rowBytesCounter{}
	pool := sql.OpenDB(countingConnector{base: rowBytesConnector{base: connector, counter: rowBytes}, counter: queries})
	b.Cleanup(func() { pool.Close() })
	pgtest.ApplyFile(b, pool, pgtest.RepoPath(b, "db.sql"))
	database := store.New(pool)
	ctx := b.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "bench-owner", "bench-owner@example.test", "Bench Owner", "Bench")
	if err != nil {
		b.Fatalf("create user: %v", err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Contacts"})
	if err != nil {
		b.Fatalf("create address book: %v", err)
	}
	const seed = `
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, birthday)
SELECT $1, 'contact-' || lpad(g::text, 5, '0'), 'contact-' || lpad(g::text, 5, '0'),
       'BEGIN:VCARD' || chr(13) || chr(10) || 'END:VCARD' || chr(13) || chr(10), 'etag-' || g,
       'Contact ' || lpad(g::text, 5, '0'), DATE '1950-01-01' + g
FROM generate_series(0, $2 - 1) AS g`
	if _, err := pool.ExecContext(ctx, seed, book.ID, contacts); err != nil {
		b.Fatalf("seed contacts: %v", err)
	}
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	h := NewDavServer(Options{Store: database, Config: unlimited})
	href := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(book.ID, fmt.Sprintf("contact-%05d", contacts/2)))
	body := propfindSelectorBody(`<D:getetag/><D:getcontenttype/>`)
	for _, depth := range []string{"0", "1"} {
		b.Run("Depth:"+depth, func(b *testing.B) {
			if rr := serveDirectAs(h, owner, "PROPFIND", href, depth, body); rr.Code != http.StatusMultiStatus {
				b.Fatalf("PROPFIND %s status = %d: %s", href, rr.Code, rr.Body.String())
			}
			queries.reset()
			rowBytes.total.Store(0)
			b.ReportAllocs()
			for b.Loop() {
				serveDirectAs(h, owner, "PROPFIND", href, depth, body)
			}
			b.ReportMetric(float64(queries.count())/float64(b.N), "queries/op")
			b.ReportMetric(float64(rowBytes.total.Load())/float64(b.N), "row-bytes/op")
		})
	}
}
