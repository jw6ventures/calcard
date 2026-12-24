package dav

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
	"github.com/lib/pq"
)

// aclPathCountingRepo counts the batched ACL reads and the paths they name,
// which a read repeating cached paths inflates without adding a statement.
type aclPathCountingRepo struct {
	store.ACLRepository
	queries int
	paths   int
}

func (r *aclPathCountingRepo) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	r.queries++
	r.paths += len(paths)
	return r.ACLRepository.ListByResources(ctx, paths)
}

func (r *aclPathCountingRepo) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	return leadingACLEntries(ctx, r.ListByResources, paths, maxEntries)
}

// calendarAccessCountingRepo counts the single-calendar access resolutions
// (GetAccessible) a request makes.
type calendarAccessCountingRepo struct {
	store.CalendarRepository
	getAccessible int
}

func (r *calendarAccessCountingRepo) GetAccessible(ctx context.Context, calendarID, userID int64) (*store.CalendarAccess, error) {
	r.getAccessible++
	return r.CalendarRepository.GetAccessible(ctx, calendarID, userID)
}

// shareeBench is a PostgreSQL store holding an owner and a sharee, its
// statements counted.
type shareeBench struct {
	database *store.Store
	queries  *davQueryCounter
	owner    *store.User
	sharee   *store.User
}

func newShareeBench(b *testing.B, schema string) *shareeBench {
	b.Helper()
	connector, err := pq.NewConnector(pgtest.Schema(b, schema))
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
		b.Fatalf("create owner: %v", err)
	}
	sharee, err := database.Users.UpsertOAuthUser(ctx, "bench-sharee", "bench-sharee@example.test", "Bench Sharee", "Bench")
	if err != nil {
		b.Fatalf("create sharee: %v", err)
	}
	return &shareeBench{database: database, queries: queries, owner: owner, sharee: sharee}
}

// grant stores, at resourcePath, one ACE per privilege naming the sharee.
func (s *shareeBench) grant(b *testing.B, resourcePath string, isGrant bool, privileges ...string) {
	b.Helper()
	shareeHref := fmt.Sprintf("/dav/principals/%d/", s.sharee.ID)
	entries := make([]store.ACLEntry, len(privileges))
	for i, privilege := range privileges {
		entries[i] = store.ACLEntry{ResourcePath: resourcePath, PrincipalHref: shareeHref, IsGrant: isGrant, Privilege: privilege}
	}
	if err := s.database.ACLEntries.SetACL(b.Context(), resourcePath, entries); err != nil {
		b.Fatalf("set ACL of %s: %v", resourcePath, err)
	}
}

// run benchmarks the sharee's PROPFIND Depth: 1 of target for each
// selection. queries/op counts every statement the request sends,
// acl_queries/op and acl_paths/op its batched ACL reads and the paths they
// name, and get_accessible/op its single-calendar access resolutions.
func (s *shareeBench) run(b *testing.B, target string, selections []struct{ name, props string }) {
	acls := &aclPathCountingRepo{ACLRepository: s.database.ACLEntries}
	calendars := &calendarAccessCountingRepo{CalendarRepository: s.database.Calendars}
	s.database.ACLEntries, s.database.Calendars = acls, calendars
	h := NewDavServer(Options{Store: s.database})
	for _, selection := range selections {
		b.Run(selection.name, func(b *testing.B) {
			body := propfindOf(selection.props)
			rr := serveDirectAs(h, s.sharee, "PROPFIND", target, "1", body)
			if rr.Code != http.StatusMultiStatus {
				b.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			s.queries.reset()
			acls.queries, acls.paths, calendars.getAccessible = 0, 0, 0
			b.ReportAllocs()
			for b.Loop() {
				serveDirectAs(h, s.sharee, "PROPFIND", target, "1", body)
			}
			b.ReportMetric(float64(s.queries.count())/float64(b.N), "queries/op")
			b.ReportMetric(float64(acls.queries)/float64(b.N), "acl_queries/op")
			b.ReportMetric(float64(acls.paths)/float64(b.N), "acl_paths/op")
			b.ReportMetric(float64(calendars.getAccessible)/float64(b.N), "get_accessible/op")
		})
	}
}

// BenchmarkPropfindCalendarHomeShareeStoreRoundTrips is a sharee's PROPFIND
// Depth: 1 of its calendar home, holding ten calendars another user shares
// with it, against PostgreSQL.
func BenchmarkPropfindCalendarHomeShareeStoreRoundTrips(b *testing.B) {
	bench := newShareeBench(b, "calcard_dav_bench_home")
	for i := range 10 {
		calendar, err := bench.database.Calendars.Create(b.Context(), store.Calendar{UserID: bench.owner.ID, Name: fmt.Sprintf("Shared %d", i)})
		if err != nil {
			b.Fatalf("create calendar: %v", err)
		}
		privileges := []string{"read", "read-free-busy"}
		if i%2 == 0 {
			privileges = append(privileges, "write")
		}
		bench.grant(b, calendarCollectionResourcePath(calendar.ID), true, privileges...)
	}
	bench.run(b, "/dav/calendars/", []struct{ name, props string }{
		{"names", `<D:displayname/><D:resourcetype/>`},
		{"privileges", `<D:current-user-privilege-set/>`},
		{"acl", `<D:acl/><D:current-user-privilege-set/>`},
	})
}

// sharedCalendarBenchMembers is how many members the shared calendar of
// BenchmarkPropfindSharedCalendarShareeStoreRoundTrips holds: more than one
// page (multistatusPageSize) of them.
const sharedCalendarBenchMembers = 300

// BenchmarkPropfindSharedCalendarShareeStoreRoundTrips is a sharee's PROPFIND
// Depth: 1 of a calendar another user shares with it for reading, holding
// sharedCalendarBenchMembers members, one denying the sharee read and one
// granting it write on its own path, against PostgreSQL.
func BenchmarkPropfindSharedCalendarShareeStoreRoundTrips(b *testing.B) {
	bench := newShareeBench(b, "calcard_dav_bench_shared_calendar")
	ctx := b.Context()
	calendar, err := bench.database.Calendars.Create(ctx, store.Calendar{UserID: bench.owner.ID, Name: "Shared"})
	if err != nil {
		b.Fatalf("create calendar: %v", err)
	}
	collectionPath := calendarCollectionResourcePath(calendar.ID)
	bench.grant(b, collectionPath, true, "read", "read-free-busy")
	for i := range sharedCalendarBenchMembers {
		uid := fmt.Sprintf("member-%03d", i)
		if _, err := bench.database.Events.Upsert(ctx, store.Event{CalendarID: calendar.ID, UID: uid, ResourceName: uid, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: "e-" + uid}); err != nil {
			b.Fatalf("create event: %v", err)
		}
	}
	bench.grant(b, objectStatePath(collectionPath, "member-000"), false, "read")
	bench.grant(b, objectStatePath(collectionPath, "member-001"), true, "write")
	bench.run(b, collectionPath+"/", []struct{ name, props string }{
		{"names", `<D:getetag/><D:displayname/>`},
		{"privileges", `<D:getetag/><D:current-user-privilege-set/>`},
		{"acl", `<D:getetag/><D:acl/><D:current-user-privilege-set/>`},
	})
}
