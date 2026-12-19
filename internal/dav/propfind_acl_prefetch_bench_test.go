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

// aclPathCountingRepo counts the paths the batched ACL reads name, which a
// read repeating cached paths inflates without adding a statement.
type aclPathCountingRepo struct {
	store.ACLRepository
	paths int
}

func (r *aclPathCountingRepo) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	r.paths += len(paths)
	return r.ACLRepository.ListByResources(ctx, paths)
}

// BenchmarkPropfindCalendarHomeShareeStoreRoundTrips is a sharee's PROPFIND
// Depth: 1 of its calendar home, holding ten calendars another user shares
// with it, against PostgreSQL; queries/op counts every statement it sends and
// acl_paths/op the paths its ACL reads name.
func BenchmarkPropfindCalendarHomeShareeStoreRoundTrips(b *testing.B) {
	connector, err := pq.NewConnector(pgtest.Schema(b, "calcard_dav_bench_home"))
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
	shareeHref := fmt.Sprintf("/dav/principals/%d/", sharee.ID)
	for i := range 10 {
		calendar, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: fmt.Sprintf("Shared %d", i)})
		if err != nil {
			b.Fatalf("create calendar: %v", err)
		}
		privileges := []string{"read", "read-free-busy"}
		if i%2 == 0 {
			privileges = append(privileges, "write")
		}
		resourcePath := fmt.Sprintf("/dav/calendars/%d", calendar.ID)
		entries := make([]store.ACLEntry, len(privileges))
		for j, privilege := range privileges {
			entries[j] = store.ACLEntry{ResourcePath: resourcePath, PrincipalHref: shareeHref, IsGrant: true, Privilege: privilege}
		}
		if err := database.ACLEntries.SetACL(ctx, resourcePath, entries); err != nil {
			b.Fatalf("share calendar: %v", err)
		}
	}
	acls := &aclPathCountingRepo{ACLRepository: database.ACLEntries}
	database.ACLEntries = acls
	h := NewDavServer(Options{Store: database})
	for _, selection := range []struct{ name, props string }{
		{"names", `<D:displayname/><D:resourcetype/>`},
		{"privileges", `<D:current-user-privilege-set/>`},
		{"acl", `<D:acl/><D:current-user-privilege-set/>`},
	} {
		b.Run(selection.name, func(b *testing.B) {
			body := propfindOf(selection.props)
			rr := serveDirectAs(h, sharee, "PROPFIND", "/dav/calendars/", "1", body)
			if rr.Code != http.StatusMultiStatus {
				b.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			queries.reset()
			acls.paths = 0
			b.ReportAllocs()
			for b.Loop() {
				serveDirectAs(h, sharee, "PROPFIND", "/dav/calendars/", "1", body)
			}
			b.ReportMetric(float64(queries.count())/float64(b.N), "queries/op")
			b.ReportMetric(float64(acls.paths)/float64(b.N), "acl_paths/op")
		})
	}
}
