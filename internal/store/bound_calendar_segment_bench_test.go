package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// BenchmarkBoundCalendarSegment measures the check a write relying on a URL
// binding makes, inside its transaction, of what a calendar segment names,
// for a segment every tenant has a calendar of: the reader's own one by name,
// among the handful shared with them, as the number of other tenants grows.
// acl_scans/op is how often the statement's plan read acl_entries.
func BenchmarkBoundCalendarSegment(b *testing.B) {
	ctx := context.Background()
	const segment = "Calendar 2"
	for _, tenants := range accessibleListingBenchTenants {
		pool, readerID := seedAccessibleListingTenants(b, tenants)
		var ownID int64
		if err := pool.QueryRowContext(ctx, `SELECT id FROM calendars WHERE user_id = $1 AND name = $2`, readerID, segment).Scan(&ownID); err != nil {
			b.Fatalf("read the reader's calendar: %v", err)
		}
		binding := URLBinding{Kind: CollectionKindCalendar, UserID: readerID, Segment: segment}
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tx, err := pool.BeginTx(ctx, pathLockedTxOptions())
				if err != nil {
					b.Fatal(err)
				}
				bound, err := boundCollectionTx(ctx, tx, binding)
				tx.Rollback()
				if err != nil {
					b.Fatalf("boundCollectionTx: %v", err)
				}
				if bound != ownID {
					b.Fatalf("segment %q bound %d, want the reader's own calendar %d", segment, bound, ownID)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(aclEntriesScanLoops(b, pool, boundCalendarCandidatesQuery, readerID, segment, strings.ToLower(segment))), "acl_scans/op")
		})
	}
}
