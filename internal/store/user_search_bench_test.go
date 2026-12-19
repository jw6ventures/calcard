package store

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

var userSearchBenchUsers = []int{1000, 10000}

// seedUserSearchBench fills a fresh schema with count users: every hundredth
// is named Zephyr, every one has an example.test email.
func seedUserSearchBench(b *testing.B, count int) *sql.DB {
	b.Helper()
	pool := pgtest.Open(b, "calcard_bench_user_search", pgtest.RepoPath(b, "db.sql"), 0)
	statements := []string{
		`INSERT INTO users (oauth_subject, primary_email, full_name)
		 SELECT 'bench-' || g, 'user' || lpad(g::text, 5, '0') || '@example.test',
		        CASE WHEN g % 100 = 0 THEN 'Zephyr ' ELSE 'User ' END || lpad(g::text, 5, '0')
		 FROM generate_series(1, $1::int) g`,
		`ANALYZE`,
	}
	for i, statement := range statements {
		var args []any
		if i == 0 {
			args = []any{count}
		}
		if _, err := pool.ExecContext(context.Background(), statement, args...); err != nil {
			b.Fatalf("seed users: %v\n%s", err, statement)
		}
	}
	return pool
}

// BenchmarkUsersListActive is the directory listing a principal search used
// to read in full; rows/op is the users it returns.
func BenchmarkUsersListActive(b *testing.B) {
	ctx := context.Background()
	for _, count := range userSearchBenchUsers {
		s := New(seedUserSearchBench(b, count))
		b.Run(fmt.Sprintf("users=%d", count), func(b *testing.B) {
			var rows int
			b.ReportAllocs()
			for b.Loop() {
				users, err := s.Users.ListActive(ctx)
				if err != nil {
					b.Fatalf("ListActive: %v", err)
				}
				rows = len(users)
			}
			b.ReportMetric(float64(rows), "rows/op")
		})
	}
}

// BenchmarkUsersListActiveContaining is the listing a principal search reads
// for the text Apple's clients send while an invitee is typed: held by every
// hundredth user's name, then by every user's email.
func BenchmarkUsersListActiveContaining(b *testing.B) {
	ctx := context.Background()
	for _, count := range userSearchBenchUsers {
		s := New(seedUserSearchBench(b, count))
		for _, needle := range []struct{ name, term string }{{"needle=1pct", "zephyr"}, {"needle=all", "example"}} {
			search := ActiveUserSearch{DisplayName: []string{needle.term}, Email: []string{needle.term}, MailtoEmail: []string{needle.term}}
			b.Run(fmt.Sprintf("users=%d/%s", count, needle.name), func(b *testing.B) {
				var rows int
				b.ReportAllocs()
				for b.Loop() {
					users, err := s.Users.ListActiveContaining(ctx, search)
					if err != nil {
						b.Fatalf("ListActiveContaining: %v", err)
					}
					rows = len(users)
				}
				b.ReportMetric(float64(rows), "rows/op")
			})
		}
	}
}
