package store

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// newContactBatchBookRowFixture is newContactBatchFixture with the pool the
// tests count the book's row writes through.
func newContactBatchBookRowFixture(t *testing.T) (contactBatchFixture, *sql.DB) {
	t.Helper()
	pool := newPostgresPool(t)
	s := New(pool)
	user, err := s.Users.UpsertOAuthUser(t.Context(), "batch-row", "batch-row@example.test", "Batch", "Row")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	book, err := s.AddressBooks.Create(t.Context(), AddressBook{UserID: user.ID, Name: "Batch"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	return contactBatchFixture{s: s, userID: user.ID, bookID: book.ID}, pool
}

// countBookRowWrites counts every update of an address_books row from now on,
// and returns a function that reports how many updates the row of bookID took
// since it last reported.
func countBookRowWrites(tb testing.TB, pool *sql.DB, bookID int64) func() int {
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
	return func() int {
		tb.Helper()
		var writes int
		if err := pool.QueryRowContext(ctx, `WITH counted AS (DELETE FROM book_row_writes WHERE address_book_id = $1 RETURNING 1) SELECT COUNT(*) FROM counted`, bookID).Scan(&writes); err != nil {
			tb.Fatalf("read address_books writes: %v", err)
		}
		return writes
	}
}

// replace is a write replacing contact, as stored, with a new body and ETag,
// decided on its metadata as an import decides it.
func (f contactBatchFixture) replace(contact *Contact, version string) ContactObjectWrite {
	write := f.write(contact.UID)
	write.RawVCard = strings.Replace(write.RawVCard, "FN:"+contact.UID, "FN:"+contact.UID+" "+version, 1)
	write.ETag = "etag-" + contact.UID + "-" + version
	write.ExpectedState = DAVResourceState{Exists: true, ID: contact.ID, UID: contact.UID, ResourceName: contact.ResourceName, ETag: contact.ETag, BodyUnread: true}
	return write
}

// A batch moves its address book's row once, after every card it wrote, by as
// much as writing the cards one at a time would: the CTag advances by one per
// card written, the sync token passes every card's stamp, a sync from the
// token before the batch reports exactly the cards it wrote, and one from the
// token after reports none. A batch of creates, of replacements, of both, and
// one in which the store refuses cards between others all write the row once;
// a batch writing nothing leaves it alone. A batch holding a write pinned on
// the book's version moves the row with each card, as writing the cards one at
// a time does, so the pin meets the version the writes before it left.
func TestPostgres_PutContactObjectsMovesTheBookRowOnceAfterItsCards(t *testing.T) {
	f, pool := newContactBatchBookRowFixture(t)
	ctx := t.Context()
	bookRowWrites := countBookRowWrites(t, pool, f.bookID)
	stored := map[string]*Contact{}
	uids := func(prefix string, n int) []string {
		names := make([]string, n)
		for i := range names {
			names[i] = fmt.Sprintf("%s-%02d", prefix, i)
		}
		return names
	}
	creates := func(names []string) []ContactObjectWrite {
		writes := make([]ContactObjectWrite, len(names))
		for i, name := range names {
			writes[i] = f.write(name)
		}
		return writes
	}
	replacements := func(names []string, version string) []ContactObjectWrite {
		writes := make([]ContactObjectWrite, len(names))
		for i, name := range names {
			writes[i] = f.replace(stored[name], version)
		}
		return writes
	}
	stale := func(name string) ContactObjectWrite {
		write := f.replace(stored[name], "stale")
		write.ExpectedState.ETag = "etag-no-longer-held"
		return write
	}
	interleave := func(a, b []ContactObjectWrite) []ContactObjectWrite {
		var writes []ContactObjectWrite
		for i := range max(len(a), len(b)) {
			if i < len(a) {
				writes = append(writes, a[i])
			}
			if i < len(b) {
				writes = append(writes, b[i])
			}
		}
		return writes
	}
	pinnedOnTheBook := func(name string) ContactObjectWrite {
		book, err := f.s.AddressBooks.GetByID(ctx, f.bookID)
		if err != nil {
			t.Fatal(err)
		}
		write := f.write(name)
		write.LockPreconditions = append(write.LockPreconditions, LockPrecondition{
			ResourcePath: addressBookCollectionLockPath(f.bookID), ReadOnly: true, StatePin: &ResourceStatePin{UpdatedAt: book.UpdatedAt},
		})
		return write
	}
	first := uids("first", MaxContactObjectBatch)

	for _, step := range []struct {
		name  string
		batch func() []ContactObjectWrite
		// refused are the positions of the writes the store refuses.
		refused []int
		// rowWritePerCard is set where the book's row is moved with each card.
		rowWritePerCard bool
	}{
		{name: "a batch of creates", batch: func() []ContactObjectWrite { return creates(first) }},
		{name: "a batch of replacements", batch: func() []ContactObjectWrite { return replacements(first, "v2") }},
		{name: "a batch of creates and replacements", batch: func() []ContactObjectWrite {
			return interleave(replacements(first[:MaxContactObjectBatch/2], "v3"), creates(uids("second", MaxContactObjectBatch/2)))
		}},
		{name: "a batch refusing cards between others", batch: func() []ContactObjectWrite {
			writes := interleave(replacements(first[:10], "v4"), creates(uids("third", 10)))
			writes = slices.Insert(writes, 5, f.write(incompressibleText(4096)))
			return slices.Insert(writes, 12, stale(first[20]))
		}, refused: []int{5, 12}},
		{name: "a batch of refused cards", batch: func() []ContactObjectWrite {
			return []ContactObjectWrite{stale(first[30]), stale(first[31]), f.write(incompressibleText(4096))}
		}, refused: []int{0, 1, 2}},
		{name: "an empty batch", batch: func() []ContactObjectWrite { return nil }},
		{name: "a batch holding a write pinned on the book's version", batch: func() []ContactObjectWrite {
			return []ContactObjectWrite{f.replace(stored[first[40]], "v5"), f.write("fourth-00"), pinnedOnTheBook("fourth-01"), f.write("fourth-02")}
		}, refused: []int{2}, rowWritePerCard: true},
	} {
		before, err := f.s.AddressBooks.GetByID(ctx, f.bookID)
		if err != nil {
			t.Fatal(err)
		}
		batch := step.batch()
		outcomes, err := f.s.PutContactObjects(ctx, batch)
		if err != nil {
			t.Fatalf("%s: PutContactObjects: %v", step.name, err)
		}
		var written []string
		for i, outcome := range outcomes {
			if slices.Contains(step.refused, i) {
				if outcome.Err == nil {
					t.Errorf("%s: write %d was stored, want it refused", step.name, i)
				}
				continue
			}
			if outcome.Err != nil || outcome.Result == nil {
				t.Fatalf("%s: write %d = %+v, want stored", step.name, i, outcome)
			}
			stored[outcome.Result.Contact.UID] = outcome.Result.Contact
			written = append(written, outcome.Result.Contact.UID)
		}

		wantRowWrites := min(len(written), 1)
		if step.rowWritePerCard {
			wantRowWrites = len(written)
		}
		if got := bookRowWrites(); got != wantRowWrites {
			t.Errorf("%s writing %d cards wrote the book's row %d times, want %d", step.name, len(written), got, wantRowWrites)
		}
		after, err := f.s.AddressBooks.GetByID(ctx, f.bookID)
		if err != nil {
			t.Fatal(err)
		}
		if after.CTag != before.CTag+int64(len(written)) {
			t.Errorf("%s writing %d cards moved the ctag from %d to %d, want %d", step.name, len(written), before.CTag, after.CTag, before.CTag+int64(len(written)))
		}
		if len(written) == 0 {
			if !after.UpdatedAt.Equal(before.UpdatedAt) {
				t.Errorf("%s writing nothing moved the sync token from %s to %s", step.name, before.UpdatedAt.Format(time.RFC3339Nano), after.UpdatedAt.Format(time.RFC3339Nano))
			}
		} else if !after.UpdatedAt.After(before.UpdatedAt) {
			t.Errorf("%s moved the sync token from %s to %s, want later", step.name, before.UpdatedAt.Format(time.RFC3339Nano), after.UpdatedAt.Format(time.RFC3339Nano))
		}
		var stampedPastToken int
		if err := pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM contacts WHERE address_book_id = $1 AND last_modified > $2`, f.bookID, after.UpdatedAt).Scan(&stampedPastToken); err != nil {
			t.Fatal(err)
		}
		if stampedPastToken != 0 {
			t.Errorf("after %s, %d cards are stamped past the book's sync token", step.name, stampedPastToken)
		}
		if got := syncedUIDs(t, f.s, f.bookID, before.UpdatedAt); !slices.Equal(got, sorted(written)) {
			t.Errorf("a sync from the token before %s reports %v, want the cards it wrote %v", step.name, got, sorted(written))
		}
		if got := syncedUIDs(t, f.s, f.bookID, after.UpdatedAt); len(got) != 0 {
			t.Errorf("a sync from the token after %s reports %v, want none", step.name, got)
		}
	}
}

// syncedUIDs is the UIDs, sorted, of the cards a sync from the token reports.
func syncedUIDs(t *testing.T, s *Store, bookID int64, token time.Time) []string {
	t.Helper()
	page, err := s.Contacts.ListChangesAfter(t.Context(), bookID, SyncCursorAt(token), true, 1000)
	if err != nil {
		t.Fatalf("sync from %s: %v", token.Format(time.RFC3339Nano), err)
	}
	if page.More || len(page.Removals) != 0 {
		t.Fatalf("sync from %s = %d members, %d removals, more %v, want members alone on one page", token.Format(time.RFC3339Nano), len(page.Members), len(page.Removals), page.More)
	}
	uids := make([]string, len(page.Members))
	for i, contact := range page.Members {
		uids[i] = contact.UID
	}
	return sorted(uids)
}

func sorted(values []string) []string {
	values = slices.Clone(values)
	slices.Sort(values)
	return values
}

// A batch the database fails part-way through stores none of its cards and
// leaves the book's CTag and sync token where they were.
func TestPostgres_PutContactObjectsFailingPartWayLeavesTheBookAsItWas(t *testing.T) {
	f, pool := newContactBatchBookRowFixture(t)
	ctx := t.Context()
	outcomes, err := f.s.PutContactObjects(ctx, []ContactObjectWrite{f.write("held")})
	if err != nil || outcomes[0].Err != nil {
		t.Fatalf("seed: %+v, %v", outcomes, err)
	}
	held := outcomes[0].Result.Contact
	if _, err := pool.ExecContext(ctx, `
CREATE FUNCTION fail_contact_write() RETURNS TRIGGER AS $$
BEGIN
    IF NEW.uid = 'fails' THEN
        RAISE EXCEPTION 'contact write failed';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER trg_fail_contact_write BEFORE INSERT OR UPDATE ON contacts FOR EACH ROW EXECUTE FUNCTION fail_contact_write()`); err != nil {
		t.Fatal(err)
	}
	before, err := f.s.AddressBooks.GetByID(ctx, f.bookID)
	if err != nil {
		t.Fatal(err)
	}
	failure := []ContactObjectWrite{f.replace(held, "v2"), f.write("before"), f.write("fails"), f.write("after")}
	if outcomes, err := f.s.PutContactObjects(ctx, failure); err == nil {
		t.Fatalf("PutContactObjects = %+v, want the database's failure", outcomes)
	}
	after, err := f.s.AddressBooks.GetByID(ctx, f.bookID)
	if err != nil {
		t.Fatal(err)
	}
	if after.CTag != before.CTag || !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Errorf("a failed batch moved the book from ctag %d, token %s to ctag %d, token %s", before.CTag, before.UpdatedAt.Format(time.RFC3339Nano), after.CTag, after.UpdatedAt.Format(time.RFC3339Nano))
	}
	for _, uid := range []string{"before", "fails", "after"} {
		if f.stored(t, uid) {
			t.Errorf("a failed batch stored %q", uid)
		}
	}
	if contact, err := f.s.Contacts.GetByUID(ctx, f.bookID, "held"); err != nil || contact == nil || contact.ETag != held.ETag {
		t.Errorf("held contact = %+v, %v, want it as it was", contact, err)
	}
	if got := syncedUIDs(t, f.s, f.bookID, before.UpdatedAt); len(got) != 0 {
		t.Errorf("a sync from the token before the failed batch reports %v, want none", got)
	}

	if _, err := pool.ExecContext(ctx, `DROP TRIGGER trg_fail_contact_write ON contacts`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.PutContactObject(ctx, f.write("alone")); err != nil {
		t.Fatalf("PutContactObject after the failed batch: %v", err)
	}
	if got, err := f.s.AddressBooks.GetByID(ctx, f.bookID); err != nil || got.CTag != before.CTag+1 {
		t.Errorf("a write after the failed batch left the book at %+v, %v, want ctag %d", got, err, before.CTag+1)
	}
}
