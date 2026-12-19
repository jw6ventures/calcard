package store

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// BenchmarkSetCollectionACL measures sharing a calendar: a change to the
// collection's ACL touches every member so sync clients re-read it. It reports
// how far each change moved the calendar's CTag, which counts the writes of the
// calendar's row the change made.
func BenchmarkSetCollectionACL(b *testing.B) {
	ctx := context.Background()
	for _, members := range []int{100, 1000, 4000} {
		pool := pgtest.Open(b, "calcard_bench_acl", pgtest.RepoPath(b, "db.sql"), 0)
		s := New(pool)
		var userID, calendarID int64
		if err := pool.QueryRowContext(ctx, `INSERT INTO users (oauth_subject, primary_email) VALUES ('acl-bench', 'acl-bench@example.test') RETURNING id`).Scan(&userID); err != nil {
			b.Fatalf("seed user: %v", err)
		}
		if err := pool.QueryRowContext(ctx, `INSERT INTO calendars (user_id, name) VALUES ($1, 'Shared') RETURNING id`, userID).Scan(&calendarID); err != nil {
			b.Fatalf("seed calendar: %v", err)
		}
		if err := seedACLTouchEvents(ctx, pool, calendarID, members); err != nil {
			b.Fatalf("seed events: %v", err)
		}
		collectionPath := "/dav/calendars/" + strconv.FormatInt(calendarID, 10)
		ctag := func(b *testing.B) int64 {
			var value int64
			if err := pool.QueryRowContext(ctx, `SELECT ctag FROM calendars WHERE id = $1`, calendarID).Scan(&value); err != nil {
				b.Fatalf("read ctag: %v", err)
			}
			return value
		}

		b.Run(fmt.Sprintf("members=%d", members), func(b *testing.B) {
			grants := [][]ACLEntry{
				{{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"}},
				{{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write"}},
			}
			before := ctag(b)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if err := s.ACLEntries.SetACL(ctx, collectionPath, grants[i%len(grants)]); err != nil {
					b.Fatalf("SetACL: %v", err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(ctag(b)-before)/float64(b.N), "ctag_moves/op")
		})
	}
}
