package contacts

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// importBookRowFixture is importFixture over a pool the tests can count the
// book's row writes through.
func importBookRowFixture(tb testing.TB) (*store.Store, *sql.DB, *store.User) {
	tb.Helper()
	pool := pgtest.Open(tb, "calcard_contacts_test", pgtest.RepoPath(tb, "db.sql"), 5)
	database := store.New(pool)
	user, err := database.Users.UpsertOAuthUser(context.Background(), "import-book-row", "import-book-row@example.test", "Import", "Row")
	if err != nil {
		tb.Fatalf("create user: %v", err)
	}
	return database, pool, user
}

// countBookRowWrites counts every update of an address_books row from now on,
// and returns a function that reports how many updates the row of a book took
// since it last reported.
func countBookRowWrites(tb testing.TB, pool *sql.DB) func(bookID int64) int {
	tb.Helper()
	ctx := context.Background()
	for _, statement := range []string{
		`CREATE TABLE book_row_writes (address_book_id BIGINT)`,
		`CREATE FUNCTION count_book_row_write() RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO book_row_writes VALUES (NEW.id);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql`,
		`CREATE TRIGGER trg_count_book_row_write AFTER UPDATE ON address_books FOR EACH ROW EXECUTE FUNCTION count_book_row_write()`,
	} {
		if _, err := pool.ExecContext(ctx, statement); err != nil {
			tb.Fatalf("count address_books writes: %v", err)
		}
	}
	return func(bookID int64) int {
		tb.Helper()
		var writes int
		if err := pool.QueryRowContext(ctx, `WITH counted AS (DELETE FROM book_row_writes WHERE address_book_id = $1 RETURNING 1) SELECT COUNT(*) FROM counted`, bookID).Scan(&writes); err != nil {
			tb.Fatalf("read address_books writes: %v", err)
		}
		return writes
	}
}

// An import moves its book's row once per batch it stores, after the batch's
// cards, by one CTag step per card: an import of a file creating cards over two
// batches, and one replacing them, each write the row twice, and a sync from
// the token before either reports every card it stored and one from the token
// after reports none.
func TestPostgres_ImportMovesTheBookRowOncePerBatch(t *testing.T) {
	database, pool, user := importBookRowFixture(t)
	ctx := t.Context()
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Import"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	bookRowWrites := countBookRowWrites(t, pool)
	const cards = importBatchSize + importBatchSize/2
	service := NewService(database)
	for _, step := range []struct {
		name string
		file string
	}{
		{name: "an import creating cards", file: threeLineCards(cards)},
		{name: "an import replacing them", file: renamedThreeLineCards(cards)},
	} {
		before, err := database.AddressBooks.GetByID(ctx, book.ID)
		if err != nil {
			t.Fatal(err)
		}
		result, err := service.ImportVCards(ctx, user, book.ID, step.file)
		if err != nil || result.Imported != cards || len(result.Skipped) != 0 {
			t.Fatalf("%s = %+v, %v, want all %d cards imported", step.name, result, err, cards)
		}
		if got := bookRowWrites(book.ID); got != 2 {
			t.Errorf("%s of %d cards in two batches wrote the book's row %d times, want twice", step.name, cards, got)
		}
		after, err := database.AddressBooks.GetByID(ctx, book.ID)
		if err != nil {
			t.Fatal(err)
		}
		if after.CTag != before.CTag+cards {
			t.Errorf("%s moved the ctag from %d to %d, want %d", step.name, before.CTag, after.CTag, before.CTag+cards)
		}
		var stampedPastToken int
		if err := pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM contacts WHERE address_book_id = $1 AND last_modified > $2`, book.ID, after.UpdatedAt).Scan(&stampedPastToken); err != nil {
			t.Fatal(err)
		}
		if stampedPastToken != 0 {
			t.Errorf("after %s, %d cards are stamped past the book's sync token", step.name, stampedPastToken)
		}
		for _, sync := range []struct {
			token time.Time
			want  int
		}{{token: before.UpdatedAt, want: cards}, {token: after.UpdatedAt, want: 0}} {
			page, err := database.Contacts.ListChangesAfter(ctx, book.ID, store.SyncCursorAt(sync.token), true, cards+10)
			if err != nil || len(page.Members) != sync.want || len(page.Removals) != 0 || page.More {
				t.Errorf("after %s, a sync from %s = %d members, %d removals, more %v, %v, want %d members", step.name,
					sync.token.Format(time.RFC3339Nano), len(page.Members), len(page.Removals), page.More, err, sync.want)
			}
		}
	}
}

// renamedThreeLineCards is threeLineCards with every card's name changed.
func renamedThreeLineCards(n int) string {
	var file []byte
	for i := range n {
		file = fmt.Appendf(file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:card-%05d\r\nFN:Renamed %d\r\nEND:VCARD\r\n", i, i)
	}
	return string(file)
}

// BenchmarkImportVCards measures an import of 1,000 new cards into an empty
// address book, twenty batches, each into a book of its own. It reports the
// writes of the book's row an import makes, counted on one more import once
// the timed ones are done so the counting does not weigh on them.
func BenchmarkImportVCards(b *testing.B) {
	const cards = 1000
	ctx := context.Background()
	database, pool, user := importBookRowFixture(b)
	service := NewService(database)
	file := threeLineCards(cards)
	newBook := func(i int) int64 {
		book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: fmt.Sprintf("Import %d", i)})
		if err != nil {
			b.Fatalf("create address book: %v", err)
		}
		return book.ID
	}
	importInto := func(bookID int64) {
		result, err := service.ImportVCards(ctx, user, bookID, file)
		if err != nil || result.Imported != cards {
			b.Fatalf("ImportVCards = %+v, %v", result, err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		bookID := newBook(i)
		b.StartTimer()
		importInto(bookID)
	}
	b.StopTimer()
	bookRowWrites := countBookRowWrites(b, pool)
	counted := newBook(b.N)
	importInto(counted)
	b.ReportMetric(float64(bookRowWrites(counted)), "book_row_writes/op")
}
