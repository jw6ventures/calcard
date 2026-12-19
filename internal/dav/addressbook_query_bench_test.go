package dav

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
	"github.com/lib/pq"
)

// bodyCountingContacts counts the contact bodies the store's body reads
// return.
type bodyCountingContacts struct {
	store.ContactRepository
	bodies atomic.Int64
}

func (c *bodyCountingContacts) ReadBodies(ctx context.Context, addressBookID int64, ids []int64, maxBytes int) (store.MemberBodies[store.Contact], error) {
	bodies, err := c.ContactRepository.ReadBodies(ctx, addressBookID, ids, maxBytes)
	c.bodies.Add(int64(len(bodies.Members)))
	return bodies, err
}

// addressBookBench is an owner's address book of cards contacts in
// PostgreSQL, counting the statements sent and the contact bodies read.
type addressBookBench struct {
	h        *DavServer
	database *store.Store
	pool     *sql.DB
	owner    *store.User
	book     *store.AddressBook
	contacts *bodyCountingContacts
	queries  *davQueryCounter
}

// newAddressBookBench seeds cards contacts shaped like an exported address
// book -- name, structured name, organization, two emails, phones, an
// address and a note -- plus the one card named Zebulon Quixote that a
// selective search finds.
func newAddressBookBench(b *testing.B, cards int) *addressBookBench {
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
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Bench"})
	if err != nil {
		b.Fatalf("create address book: %v", err)
	}
	const card = `'BEGIN:VCARD' || e'\r\n' || 'VERSION:3.0' || e'\r\n' || 'UID:card-' || k || e'\r\n' ||
		'FN:Person' || k || ' Surname' || (k % 97) || e'\r\n' || 'N:Surname' || (k % 97) || ';Person' || k || ';;;' || e'\r\n' ||
		'ORG:Example Corporation ' || (k % 13) || e'\r\n' ||
		'EMAIL;TYPE=INTERNET,WORK:person' || k || '@example.test' || e'\r\n' ||
		'EMAIL;TYPE=INTERNET,HOME:p' || k || '@mail.example.org' || e'\r\n' ||
		'TEL;TYPE=CELL:+1 555 01' || lpad(k::text, 5, '0') || e'\r\n' || 'TEL;TYPE=WORK:+1 555 02' || lpad(k::text, 5, '0') || e'\r\n' ||
		'ADR;TYPE=HOME:;;' || k || ' Main Street;Springfield;IL;62701;USA' || e'\r\n' ||
		'NOTE:Met at the conference in ' || (2000 + k % 25) || '. Prefers email over phone calls and' || e'\r\n' ||
		'  replies within a day.' || e'\r\n' || 'END:VCARD' || e'\r\n'`
	if _, err := pool.ExecContext(ctx, `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag)
		SELECT $1, 'card-' || k, 'card-' || k, `+card+`, 'etag-' || k FROM generate_series(1, $2::int) k`, book.ID, cards); err != nil {
		b.Fatalf("seed contacts: %v", err)
	}
	zebulon := buildVCard("3.0", "UID:zebulon", "FN:Zebulon Quixote", "N:Quixote;Zebulon;;;", "EMAIL:zq@example.test")
	if _, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "zebulon", ResourceName: "zebulon", RawVCard: zebulon, ETag: "etag-zebulon"}); err != nil {
		b.Fatalf("seed zebulon: %v", err)
	}
	if _, err := pool.ExecContext(ctx, `ANALYZE contacts`); err != nil {
		b.Fatalf("analyze: %v", err)
	}
	contacts := &bodyCountingContacts{ContactRepository: database.Contacts}
	database.Contacts = contacts
	return &addressBookBench{h: NewDavServer(Options{Store: database}), database: database, pool: pool, owner: owner, book: book, contacts: contacts, queries: queries}
}

func (bench *addressBookBench) collection() string {
	return fmt.Sprintf("/dav/addressbooks/%d/", bench.book.ID)
}

// run serves the owner's request once to check it with ok, then reports the
// statements and contact bodies each further one costs.
func (bench *addressBookBench) run(b *testing.B, body string, ok func(davMultistatus) error) {
	b.Helper()
	rr := serveDirectAs(bench.h, bench.owner, "REPORT", bench.collection(), "1", body)
	if rr.Code != http.StatusMultiStatus {
		b.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	ms, err := parseMultistatus(rr.Body.Bytes())
	if err == nil {
		err = ok(ms)
	}
	if err != nil {
		b.Fatalf("REPORT answer: %v", err)
	}
	bench.queries.reset()
	bench.contacts.bodies.Store(0)
	b.ReportAllocs()
	for b.Loop() {
		serveDirectAs(bench.h, bench.owner, "REPORT", bench.collection(), "1", body)
	}
	b.ReportMetric(float64(bench.queries.count())/float64(b.N), "queries/op")
	b.ReportMetric(float64(bench.contacts.bodies.Load())/float64(b.N), "bodies/op")
}

// BenchmarkAddressbookQueryTextMatch is a contact search as Apple Contacts
// and Thunderbird send one per keystroke: an FN contains-match over a book of
// 5000 cards. The selective search is matched by one card; the non-ASCII one
// by none, and is a search the store cannot pre-filter, so every body is read
// and judged.
func BenchmarkAddressbookQueryTextMatch(b *testing.B) {
	bench := newAddressBookBench(b, 5000)
	query := func(needle string) string {
		return `<C:addressbook-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/></D:prop>` +
			`<C:filter><C:prop-filter name="FN"><C:text-match collation="i;unicode-casemap" match-type="contains">` + needle + `</C:text-match></C:prop-filter></C:filter>` +
			`</C:addressbook-query>`
	}
	b.Run("selective", func(b *testing.B) {
		want := bench.collection() + "zebulon.vcf"
		bench.run(b, query("zebul"), func(ms davMultistatus) error {
			if len(ms.Responses) != 1 || len(ms.Responses[0].Hrefs) != 1 || ms.Responses[0].Hrefs[0] != want {
				return fmt.Errorf("responses = %+v, want only %s", ms.Responses, want)
			}
			return nil
		})
	})
	b.Run("non-ascii-needle", func(b *testing.B) {
		bench.run(b, query("quixoté"), func(ms davMultistatus) error {
			if len(ms.Responses) != 0 {
				return fmt.Errorf("responses = %+v, want none", ms.Responses)
			}
			return nil
		})
	})
}

// BenchmarkAddressBookSyncRemovalsOwnerStoreRoundTrips is the owner's
// sync-collection of an address book since a token, after 50 of its cards
// were deleted.
func BenchmarkAddressBookSyncRemovalsOwnerStoreRoundTrips(b *testing.B) {
	bench := newAddressBookBench(b, 200)
	initial := serveDirectAs(bench.h, bench.owner, "REPORT", bench.collection(), "1", syncCollectionBody(""))
	listing, err := parseMultistatus(initial.Body.Bytes())
	if err != nil || listing.SyncToken == "" {
		b.Fatalf("initial sync = %d, %v: %s", initial.Code, err, initial.Body.String())
	}
	for k := 1; k <= 50; k++ {
		if rr := serveDirectAs(bench.h, bench.owner, http.MethodDelete, fmt.Sprintf("%scard-%d.vcf", bench.collection(), k), "", ""); rr.Code != http.StatusNoContent {
			b.Fatalf("DELETE card-%d = %d: %s", k, rr.Code, rr.Body.String())
		}
	}
	removed := bench.collection() + "card-50.vcf"
	bench.run(b, syncCollectionBody(listing.SyncToken), func(ms davMultistatus) error {
		for _, response := range ms.Responses {
			if len(response.Hrefs) == 1 && response.Hrefs[0] == removed && strings.Contains(response.Status, "404") {
				return nil
			}
		}
		return fmt.Errorf("no 404 response for %s in %+v", removed, ms.Responses)
	})
}
