package dav

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// newPrefilterPostgresBook stores cards in a new address book of a new user,
// in order, and returns them as stored, in id order.
func newPrefilterPostgresBook(t *testing.T, database *store.Store, cards []prefilterCorpusCard) (*store.User, string, []store.Contact) {
	t.Helper()
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "prefilter-owner", "prefilter-owner@example.test", "Prefilter", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Prefilter"})
	if err != nil {
		t.Fatal(err)
	}
	stored := make([]store.Contact, len(cards))
	for i, card := range cards {
		contact, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: card.name, ResourceName: card.name, RawVCard: card.body, ETag: "etag-" + card.name})
		if err != nil {
			t.Fatalf("store %s: %v", card.name, err)
		}
		if contact.RawVCard != card.body {
			t.Fatalf("%s stored as %q, want %q", card.name, contact.RawVCard, card.body)
		}
		stored[i] = *contact
	}
	return owner, fmt.Sprintf("/dav/addressbooks/%d/", book.ID), stored
}

// The SQL term match is what the pre-filter trusts, so every filter is run
// against PostgreSQL and checked against the in-memory filter judging every
// card: under the database's own collation, and again with the stored cards
// under a Turkish collation, whose lowercasing of I differs from every
// fold the collations do. Neither may change an answer.
func TestPostgres_AddressBookQueryPrefilterAnswersTheExactFilter(t *testing.T) {
	var pool *sql.DB
	database := openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
		var err error
		pool, err = sql.Open("postgres", dsn)
		return pool, err
	})
	var collate, ctype string
	if err := pool.QueryRowContext(t.Context(), `SELECT datcollate, datctype FROM pg_database WHERE datname = current_database()`).Scan(&collate, &ctype); err != nil {
		t.Fatal(err)
	}
	owner, bookHref, cards := newPrefilterPostgresBook(t, database, prefilterCorpus)
	h := NewDavServer(Options{Store: database})

	t.Run("database collation "+collate+" ctype "+ctype, func(t *testing.T) {
		if pushed := checkPrefilterAgainstExactFilter(t, h, owner, bookHref, cards); pushed == 0 {
			t.Fatal("no query was pre-filtered; the corpus checks nothing")
		}
	})
	t.Run("tr-TR-x-icu", func(t *testing.T) {
		var available bool
		if err := pool.QueryRowContext(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_collation WHERE collname = 'tr-TR-x-icu')`).Scan(&available); err != nil {
			t.Fatal(err)
		}
		if !available {
			t.Skip("the server has no ICU Turkish collation")
		}
		if _, err := pool.ExecContext(t.Context(), `ALTER TABLE contacts ALTER COLUMN raw_vcard TYPE text COLLATE "tr-TR-x-icu"`); err != nil {
			t.Fatal(err)
		}
		checkPrefilterAgainstExactFilter(t, h, owner, bookHref, cards)
	})
}

// Against PostgreSQL too, a selective search reads only the bodies the term
// match keeps.
func TestPostgres_AddressBookQueryTextMatchReadsOnlyCandidateBodies(t *testing.T) {
	database := newDAVPostgresStore(t)
	cards := selectiveSearchCards()
	owner, bookHref, _ := newPrefilterPostgresBook(t, database, cards)
	counting := &bodyCountingContacts{ContactRepository: database.Contacts}
	database.Contacts = counting
	h := NewDavServer(Options{Store: database})

	rr := serveDirectAs(h, owner, "REPORT", bookHref, "1", selectiveSearchQuery)
	decodeMultistatus(t, rr).assertHrefs(t, bookHref+"folded.vcf")
	if got := counting.bodies.Load(); got != selectiveSearchBodies {
		t.Errorf("search read %d bodies of a %d-card book, want %d", got, len(cards), selectiveSearchBodies)
	}
}

// termJudgingContacts counts the contacts whose bodies PostgreSQL tested for
// a term, which are the rows a term page returns
// (TestPostgres_ContactTermPageJudgesOnlyTheRowsItReturns).
type termJudgingContacts struct {
	store.ContactRepository
	judged int
}

func (c *termJudgingContacts) ListMetadataForBookPageAfterWithTerms(ctx context.Context, addressBookID, afterID int64, limit int, terms []string) ([]store.ContactTermRow, error) {
	rows, err := c.ContactRepository.ListMetadataForBookPageAfterWithTerms(ctx, addressBookID, afterID, limit, terms)
	c.judged += len(rows)
	return rows, err
}

// Against PostgreSQL too, the term pre-filter judges no body past the
// candidate-row budget and answers what judging every allowed card answers.
// The books are kept small, as each card is stored by its own write.
func TestPostgres_AddressBookQueryPrefilterJudgesNoBodyPastTheRowBudget(t *testing.T) {
	for _, tc := range []rowBudgetCase{
		{name: "budget of one", budget: 1, contacts: 5},
		{name: "budget under a page", budget: 4, contacts: 10},
		{name: "budget at the book", budget: 10, contacts: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := newDAVPostgresStore(t)
			owner, bookHref, _ := newPrefilterPostgresBook(t, database, rowBudgetCards(tc.contacts))
			judging := &termJudgingContacts{ContactRepository: database.Contacts}
			database.Contacts = judging
			h := NewDavServer(Options{Config: rowBudgetConfig(tc.budget), Store: database})

			rr := serveDirectAs(h, owner, "REPORT", bookHref, "1", selectiveSearchQuery)
			checkRowBudgetAnswer(t, rr, bookHref, tc)
			if allowed := min(tc.budget, tc.contacts); judging.judged == 0 || judging.judged > allowed {
				t.Errorf("the pre-filter judged %d bodies, want between 1 and the %d the budget allows", judging.judged, allowed)
			}
		})
	}
}
