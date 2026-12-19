package dav

import (
	"database/sql"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/lib/pq"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// A generated birthday resource is read from the one contact its name
// identifies, under any row budget, and PostgreSQL answers that read exactly
// as the whole birthday set answered it: only books the user owns, only
// contacts with a birthday, UIDs compared octet for octet, and a name decoding
// to text the database cannot hold (a NUL, invalid UTF-8) is no resource
// rather than a failed query.
func TestPostgres_BirthdayEventMatchesFullGeneration(t *testing.T) {
	db, queries := newDAVPostgresStoreCountingQueries(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "birthday-owner", "birthday-owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	other, err := db.Users.UpsertOAuthUser(ctx, "birthday-other", "birthday-other@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	newBook := func(userID int64, name string) int64 {
		book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: userID, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return book.ID
	}
	first, second, foreign := newBook(owner.ID, "first"), newBook(owner.ID, "second"), newBook(other.ID, "foreign")
	var names []string
	add := func(bookID int64, uid, cardLines string) {
		raw := "BEGIN:VCARD\r\nVERSION:3.0\r\n" + cardLines + "END:VCARD\r\n"
		if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: bookID, UID: uid, ResourceName: fmt.Sprintf("r%d", len(names)), RawVCard: raw, ETag: fmt.Sprintf("e%d", len(names))}); err != nil {
			t.Fatalf("store contact %q: %v", uid, err)
		}
		names = append(names, birthdayEventUID(bookID, uid))
	}
	add(first, "alice", "FN:Alice\r\nBDAY:1990-05-15\r\n")
	add(first, "no-year", "FN:Nora\r\nBDAY:--0229\r\n")
	add(first, "no-fn", "BDAY:1985-07-02\r\n")
	add(first, "legacy-blank", "FN:Legacy\r\nBDAY:1985-07-03\r\n")
	add(first, "1-x", "FN:Dash\r\nBDAY:1970-01-01\r\n")
	add(first, "a-b@c/d%41;e,f\\g", "FN:Tricky\r\nBDAY:1999-12-31\r\n")
	add(first, "x@calcard", "FN:Suffix\r\nBDAY:2001-08-08\r\n")
	add(first, "ctl\x01uid", "FN:Control\r\nBDAY:2002-09-09\r\n")
	add(first, "Ünïcødé", "FN:Unicode\r\nBDAY:2003-10-10\r\n")
	add(first, strings.Repeat("long-", 400), "FN:Long\r\nBDAY:2004-11-11\r\n")
	add(first, "no-birthday", "FN:Nobody\r\n")
	add(second, "alice", "FN:Alice at work\r\nBDAY:1991-06-16\r\n")
	add(foreign, "private", "FN:Private\r\nBDAY:1981-04-04\r\n")
	// Rows written before blank names were normalized on write still hold them.
	if err := execRetrySQLErr(ctx, db, `UPDATE contacts SET display_name = '  ' WHERE uid = 'legacy-blank'`); err != nil {
		t.Fatal(err)
	}
	names = append(names,
		fmt.Sprintf("birthday-%d-nobody@calcard", first),
		fmt.Sprintf("birthday-%d-%%00@calcard", first),
		fmt.Sprintf("birthday-%d-\xff@calcard", first),
		fmt.Sprintf("birthday-%d-alice@calcard", foreign+1000),
		"birthday-x-alice@calcard",
	)

	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	for _, cfg := range []*config.Config{unlimited, {}} {
		h := NewDavServer(Options{Store: db, Config: cfg})
		events, err := h.generateBirthdayEvents(ctx, owner.ID)
		if err != nil {
			t.Fatalf("generateBirthdayEvents: %v", err)
		}
		found := 0
		for _, name := range names {
			var want *store.Event
			for i := range events {
				if events[i].UID == name {
					want = &events[i]
					break
				}
			}
			queries.reset()
			got, err := h.birthdayEvent(ctx, owner, name)
			if err != nil {
				t.Errorf("birthdayEvent(%q): %v", name, err)
				continue
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("birthdayEvent(%q) = %+v, want %+v", name, got, want)
			}
			if n := queries.count(); n > 2 {
				t.Errorf("birthdayEvent(%q) sent %d statements, want at most 2:\n%s", name, n, queries.summary())
			}
			if got != nil {
				found++
			}
		}
		if want := 11; found != want {
			t.Errorf("%d names found an event, want %d", found, want)
		}
	}
}

// BenchmarkBirthdayEventGetStoreRoundTrips is BenchmarkBirthdayEventGet
// against PostgreSQL: the statements one GET sends, and its time, as the
// user's birthday set grows.
func BenchmarkBirthdayEventGetStoreRoundTrips(b *testing.B) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	for _, contacts := range []int{100, 1000, 5000} {
		bench := newBirthdayStoreBench(b, contacts)
		for _, budget := range []struct {
			name string
			cfg  *config.Config
		}{
			{name: "budget=default", cfg: &config.Config{}},
			{name: "budget=off", cfg: unlimited},
		} {
			b.Run(fmt.Sprintf("%s/contacts=%d", budget.name, contacts), func(b *testing.B) {
				h := NewDavServer(Options{Store: bench.db, Config: budget.cfg})
				if rr := serveDirectAs(h, bench.owner, http.MethodGet, bench.href, "", ""); rr.Code != http.StatusOK {
					b.Fatalf("GET %s status = %d: %s", bench.href, rr.Code, rr.Body.String())
				}
				bench.queries.reset()
				b.ReportAllocs()
				for b.Loop() {
					serveDirectAs(h, bench.owner, http.MethodGet, bench.href, "", "")
				}
				b.ReportMetric(float64(bench.queries.count())/float64(b.N), "queries/op")
			})
		}
	}
}

type birthdayStoreBench struct {
	db      *store.Store
	owner   *store.User
	href    string
	queries *davQueryCounter
}

func newBirthdayStoreBench(b *testing.B, contacts int) *birthdayStoreBench {
	b.Helper()
	connector, err := pq.NewConnector(pgtest.Schema(b, "calcard_dav_bench"))
	if err != nil {
		b.Fatalf("open PostgreSQL schema: %v", err)
	}
	queries := &davQueryCounter{}
	pool := sql.OpenDB(countingConnector{base: connector, counter: queries})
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
	if _, err := pool.ExecContext(ctx, `ANALYZE contacts`); err != nil {
		b.Fatalf("analyze contacts: %v", err)
	}
	return &birthdayStoreBench{
		db:      database,
		owner:   owner,
		href:    calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(book.ID, fmt.Sprintf("contact-%05d", contacts/2))),
		queries: queries,
	}
}
