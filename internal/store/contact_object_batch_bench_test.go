package store

import (
	"context"
	"fmt"
	"testing"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// BenchmarkPutContactObjects measures one batch of MaxContactObjectBatch
// writes to an address book: creates, which the batch inserts in one
// statement, and replacements, which it writes one at a time. It reports the
// writes of the book's row a batch makes, counted on one more batch once the
// timed ones are done so the counting does not weigh on them.
func BenchmarkPutContactObjects(b *testing.B) {
	for _, kind := range []string{"creates", "replacements"} {
		b.Run(kind, func(b *testing.B) {
			ctx := context.Background()
			pool := pgtest.Open(b, "calcard_bench_contact_batch", pgtest.RepoPath(b, "db.sql"), 0)
			s := New(pool)
			user, err := s.Users.UpsertOAuthUser(ctx, "batch-bench", "batch-bench@example.test", "Batch", "Bench")
			if err != nil {
				b.Fatalf("create user: %v", err)
			}
			book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: user.ID, Name: "Batch"})
			if err != nil {
				b.Fatalf("create address book: %v", err)
			}
			f := contactBatchFixture{s: s, userID: user.ID, bookID: book.ID}
			stored := make([]*Contact, MaxContactObjectBatch)
			batch := func(round int) []ContactObjectWrite {
				writes := make([]ContactObjectWrite, MaxContactObjectBatch)
				for i := range writes {
					if kind == "creates" || round == 0 {
						writes[i] = f.write(fmt.Sprintf("card-%d-%02d", round, i))
					} else {
						writes[i] = f.replace(stored[i], fmt.Sprint(round))
					}
				}
				return writes
			}
			put := func(round int) {
				outcomes, err := s.PutContactObjects(ctx, batch(round))
				if err != nil {
					b.Fatalf("PutContactObjects: %v", err)
				}
				for i, outcome := range outcomes {
					if outcome.Err != nil {
						b.Fatalf("write %d: %v", i, outcome.Err)
					}
					stored[i] = outcome.Result.Contact
				}
			}
			put(0)

			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				put(i + 1)
			}
			b.StopTimer()
			bookRowWrites := countBookRowWrites(b, pool, book.ID)
			put(b.N + 1)
			b.ReportMetric(float64(bookRowWrites()), "book_row_writes/op")
			b.ReportMetric(MaxContactObjectBatch, "cards/op")
		})
	}
}
