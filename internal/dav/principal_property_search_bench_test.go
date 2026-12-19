package dav

import (
	"database/sql"
	"fmt"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
	"github.com/lib/pq"
)

var principalPropertySearchBenchUsers = []int{1000, 10000}

// principalPropertySearchBenchNeedles are the text of the benchmark's
// searches: one held by every hundredth user's name, one by every user's email.
var principalPropertySearchBenchNeedles = []struct{ name, match string }{
	{"needle=1pct", "zephyr"},
	{"needle=all", "example"},
}

// principalPropertySearchBenchProps are what the benchmark's searches ask of
// each principal: what Apple's clients ask while an invitee is typed, and the
// same with the properties that decorate each answer from its ACL.
var principalPropertySearchBenchProps = []struct{ name, props string }{
	{"props=names", searchDisplayName + `<d:principal-URL/>` + searchAddress},
	{"props=acl", searchDisplayName + `<d:acl/><d:current-user-privilege-set/>`},
}

// principalPropertySearchBenchBody is the search Apple's clients send while an
// invitee is typed: any of the three searchable properties holding the text.
func principalPropertySearchBenchBody(match, props string) string {
	return principalSearchRequestBody("anyof", props,
		principalSearchTerm{searchDisplayName, match},
		principalSearchTerm{searchEmail, match},
		principalSearchTerm{searchAddress, match})
}

// principalPropertySearchBenchUser is the user with id among users: every
// hundredth is a Zephyr, and every tenth grants every authenticated user read
// on its principal.
func principalPropertySearchBenchUser(id int64) store.User {
	name := fmt.Sprintf("User %05d", id)
	if id%100 == 0 {
		name = fmt.Sprintf("Zephyr %05d", id)
	}
	return store.User{ID: id, PrimaryEmail: fmt.Sprintf("user%05d@example.test", id), FullName: name}
}

// BenchmarkPrincipalPropertySearch measures the search over a directory of
// users held by the package's fakes; acl_queries/op counts the ACL reads.
func BenchmarkPrincipalPropertySearch(b *testing.B) {
	for _, count := range principalPropertySearchBenchUsers {
		users := make([]store.User, count)
		var entries []store.ACLEntry
		for i := range users {
			id := int64(i + 1)
			users[i] = principalPropertySearchBenchUser(id)
			if id%10 == 0 {
				entries = append(entries, principalReadGrant(id, "DAV:authenticated", 0))
			}
		}
		repo := newPrincipalSearchUserRepo(users...)
		for _, needle := range principalPropertySearchBenchNeedles {
			for _, props := range principalPropertySearchBenchProps {
				b.Run(fmt.Sprintf("users=%d/%s/%s", count, needle.name, props.name), func(b *testing.B) {
					acls := &fakeACLRepo{entries: entries}
					h := NewDavServer(Options{Store: &store.Store{Users: repo, ACLEntries: acls}})
					body := principalPropertySearchBenchBody(needle.match, props.props)
					requester := &users[0]
					if rr := serveDirectAs(h, requester, "REPORT", "/dav/principals/", "", body); rr.Code != http.StatusMultiStatus {
						b.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
					}
					acls.listByResourcesCalls = 0
					b.ReportAllocs()
					for b.Loop() {
						serveDirectAs(h, requester, "REPORT", "/dav/principals/", "", body)
					}
					b.ReportMetric(float64(acls.listByResourcesCalls)/float64(b.N), "acl_queries/op")
				})
			}
		}
	}
}

// BenchmarkPrincipalPropertySearchStore is BenchmarkPrincipalPropertySearch
// against PostgreSQL; queries/op counts every statement the search sends.
func BenchmarkPrincipalPropertySearchStore(b *testing.B) {
	for _, count := range principalPropertySearchBenchUsers {
		database, queries, requester := seedPrincipalPropertySearchBench(b, count)
		h := NewDavServer(Options{Store: database})
		for _, needle := range principalPropertySearchBenchNeedles {
			for _, props := range principalPropertySearchBenchProps {
				b.Run(fmt.Sprintf("users=%d/%s/%s", count, needle.name, props.name), func(b *testing.B) {
					body := principalPropertySearchBenchBody(needle.match, props.props)
					if rr := serveDirectAs(h, requester, "REPORT", "/dav/principals/", "", body); rr.Code != http.StatusMultiStatus {
						b.Fatalf("status = %d, want 207: %s", rr.Code, rr.Body.String())
					}
					queries.reset()
					b.ReportAllocs()
					for b.Loop() {
						serveDirectAs(h, requester, "REPORT", "/dav/principals/", "", body)
					}
					b.ReportMetric(float64(queries.count())/float64(b.N), "queries/op")
				})
			}
		}
	}
}

// seedPrincipalPropertySearchBench fills a fresh schema with count users made
// as principalPropertySearchBenchUser makes them, and their grants.
func seedPrincipalPropertySearchBench(b *testing.B, count int) (*store.Store, *davQueryCounter, *store.User) {
	b.Helper()
	connector, err := pq.NewConnector(pgtest.Schema(b, "calcard_dav_bench_search"))
	if err != nil {
		b.Fatalf("open PostgreSQL schema: %v", err)
	}
	queries := &davQueryCounter{}
	pool := sql.OpenDB(countingConnector{base: connector, counter: queries})
	b.Cleanup(func() { pool.Close() })
	pgtest.ApplyFile(b, pool, pgtest.RepoPath(b, "db.sql"))
	statements := []string{
		`INSERT INTO users (oauth_subject, primary_email, full_name)
		 SELECT 'bench-' || g, 'user' || lpad(g::text, 5, '0') || '@example.test',
		        CASE WHEN g % 100 = 0 THEN 'Zephyr ' ELSE 'User ' END || lpad(g::text, 5, '0')
		 FROM generate_series(1, $1::int) g`,
		`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
		 SELECT '/dav/principals/' || id, 'DAV:authenticated', TRUE, 'read' FROM users WHERE id % 10 = 0`,
		`ANALYZE`,
	}
	ctx := b.Context()
	for i, statement := range statements {
		var args []any
		if i == 0 {
			args = []any{count}
		}
		if _, err := pool.ExecContext(ctx, statement, args...); err != nil {
			b.Fatalf("seed principals: %v\n%s", err, statement)
		}
	}
	database := store.New(pool)
	requester, err := database.Users.GetByEmail(ctx, "user00001@example.test")
	if err != nil || requester == nil {
		b.Fatalf("read the requester: %v", err)
	}
	return database, queries, requester
}
