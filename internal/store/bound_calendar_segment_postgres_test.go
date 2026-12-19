package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// referenceBoundCalendarCandidatesQuery is boundCollectionTx's calendar
// statement as it read before it was narrowed to the calendars the user owns
// or that a grant entry naming them is stored at: every tenant's calendar of
// the segment's slug or name was tested against the access predicates. The
// narrowed statement must return what this returns for every user and segment.
var referenceBoundCalendarCandidatesQuery = `
SELECT c.id, c.user_id = $1, c.slug, c.name
FROM calendars c
WHERE (c.slug = $3 OR c.name = $2)
  AND (c.user_id = $1 OR ` + calendarACLAnyAccessExpr("$1") + ` OR ` + calendarObjectACLAnyAccessExpr("$1") + `)`

// TestPostgres_BoundCalendarCandidatesMatchTheReferenceForEveryUserAndSegment
// compares the statement with the reference on the accessible-listing fixture
// extended with calendars every tenant has under the same name and slug,
// shared with the fixture's two sharees every way an entry can grant, refuse
// or miss one, for every user and every name, slug and uppercased slug stored.
func TestPostgres_BoundCalendarCandidatesMatchTheReferenceForEveryUserAndSegment(t *testing.T) {
	pool := newPostgresPool(t)
	f := seedAccessibleListingFixture(t, pool)
	f.seedSameNamedCalendars()

	segments := []string{"no-such-calendar"}
	for _, row := range queryRowStrings(t, pool, `
SELECT name FROM calendars
UNION SELECT slug FROM calendars WHERE slug IS NOT NULL
UNION SELECT upper(slug) FROM calendars WHERE slug IS NOT NULL`) {
		segments = append(segments, row[0])
	}

	sharedRows := 0
	for _, userID := range f.users {
		for _, segment := range segments {
			args := []any{userID, segment, strings.ToLower(segment)}
			want := sortedRowStrings(queryRowStrings(t, pool, referenceBoundCalendarCandidatesQuery, args...))
			got := sortedRowStrings(queryRowStrings(t, pool, boundCalendarCandidatesQuery, args...))
			if !slices.Equal(got, want) {
				t.Fatalf("user %d segment %q: rows =\n%s\nwant\n%s", f.userIndex[userID], segment, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			for _, row := range want {
				if strings.HasPrefix(strings.SplitN(row, " | ", 3)[1], "f") {
					sharedRows++
				}
			}
		}
	}
	if sharedRows == 0 {
		t.Fatal("no segment named a calendar shared with its user; the fixture exercises nothing but owned calendars")
	}
}

func sortedRowStrings(rows [][]string) []string {
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, strings.Join(row, " | "))
	}
	slices.Sort(out)
	return out
}

// seedSameNamedCalendars gives every user a Default calendar without a slug,
// as ensureDefaultCalendar creates it, and a Team calendar of slug team, and
// shares other tenants' ones with the fixture's sharees every way the access
// predicates distinguish, at the collection or at a member only.
func (f *accessListingFixture) seedSameNamedCalendars() {
	f.t.Helper()
	sharee, unslashed := fmt.Sprintf("/dav/principals/%d/", f.users[0]), fmt.Sprintf("/dav/principals/%d", f.users[3])
	defaults, teams := map[int64]int64{}, map[int64]int64{}
	for _, user := range f.users {
		defaults[user] = f.addNamedCalendar(user, "Default", nil)
		teams[user] = f.addNamedCalendar(user, "Team", "team")
	}
	// A name one user gives a calendar is another's slug, and a name differs
	// from a slug of the same letters only by case.
	f.addNamedCalendar(f.users[2], "team", "team-two")
	f.addNamedCalendar(f.users[3], "TEAM", nil)

	collectionGrant := teams[f.users[4]]
	f.entry(calendarPath(collectionGrant), sharee, true, "read", 0)
	f.entry(calendarPath(collectionGrant), unslashed, true, "write", 0)

	denyFirst := teams[f.users[5]]
	f.entry(calendarPath(denyFirst), sharee, false, "read", 0)
	f.entry(calendarPath(denyFirst), sharee, true, "read", 1)

	grantFirst := teams[f.users[6]]
	f.entry(calendarPath(grantFirst), unslashed, true, "read", 0)
	f.entry(calendarPath(grantFirst), unslashed, false, "read", 1)

	objectOnly := teams[f.users[7]]
	objectOnlyEvents := []string{f.addEvent(objectOnly), f.addEvent(objectOnly)}
	f.entry(objectOnlyEvents[1], sharee, true, "read", 0)
	f.entry(objectOnlyEvents[0], unslashed, false, "read", 0)

	f.entry(calendarPath(teams[f.users[8]]), "DAV:authenticated", true, "write-content", 0)
	f.entry(calendarPath(defaults[f.users[2]]), "DAV:all", true, "read", 0)

	objectDenied := defaults[f.users[4]]
	objectDeniedEvents := []string{f.addEvent(objectDenied), f.addEvent(objectDenied)}
	f.entry(calendarPath(objectDenied), unslashed, true, "read", 0)
	f.entry(objectDeniedEvents[0], unslashed, false, "all", 0)
	f.entry(objectDeniedEvents[1], sharee, true, "unbind", 0)

	for _, path := range []string{
		"/dav/calendars/0" + fmt.Sprint(defaults[f.users[5]]),
		calendarPath(defaults[f.users[6]]) + "/",
		calendarPath(defaults[f.users[6]]) + "/missing.ics",
		"/dav/calendars/Default",
	} {
		f.entry(path, sharee, true, "read", 0)
	}
	f.seedRandomEntries()
}

func (f *accessListingFixture) addNamedCalendar(owner int64, name string, slug any) int64 {
	f.t.Helper()
	var id int64
	if err := f.pool.QueryRow(`INSERT INTO calendars (user_id, name, slug) VALUES ($1, $2, $3) RETURNING id`, owner, name, slug).Scan(&id); err != nil {
		f.t.Fatal(err)
	}
	f.calendars = append(f.calendars, id)
	return id
}

// sameNamedCalendarTenants are the calendars seedSameNamedCalendarTenants
// gives the reader and the tenants sharing with them.
type sameNamedCalendarTenants struct {
	reader                         int64
	ownDefault, ownTeam            int64
	sharedDefault, travel          int64
	projectsGranted, projectsEvent int64
}

// seedSameNamedCalendarTenants stores a reader and tenants other users, each
// owning a Default calendar without a slug and a Team calendar of slug team.
// Tenants share with the reader one tenant's Default, one's Travel (slug
// travel), and two tenants' Projects (slug projects), one at the collection
// and one at a member only; one tenant's Team refuses the reader before it
// grants them.
func seedSameNamedCalendarTenants(tb testing.TB, pool *sql.DB, tenants int) sameNamedCalendarTenants {
	tb.Helper()
	ctx := context.Background()
	exec := func(query string, args ...any) {
		tb.Helper()
		if _, err := pool.ExecContext(ctx, query, args...); err != nil {
			tb.Fatalf("seed tenants: %v\n%s", err, query)
		}
	}
	calendarOf := func(tenant int, slug string) int64 {
		tb.Helper()
		var id int64
		if err := pool.QueryRowContext(ctx, `SELECT c.id FROM calendars c JOIN users u ON u.id = c.user_id WHERE u.oauth_subject = $1 AND c.slug IS NOT DISTINCT FROM NULLIF($2, '')`,
			fmt.Sprintf("bound-tenant-%d", tenant), slug).Scan(&id); err != nil {
			tb.Fatalf("read tenant %d's calendar %q: %v", tenant, slug, err)
		}
		return id
	}
	exec(`INSERT INTO users (oauth_subject, primary_email)
	      SELECT 'bound-tenant-' || g, 'bound-tenant-' || g || '@example.test' FROM generate_series(0, $1::int) g`, tenants)
	exec(`INSERT INTO calendars (user_id, name) SELECT id, 'Default' FROM users`)
	exec(`INSERT INTO calendars (user_id, name, slug) SELECT id, 'Team', 'team' FROM users`)
	exec(`INSERT INTO calendars (user_id, name, slug) SELECT id, 'Travel', 'travel' FROM users WHERE oauth_subject = 'bound-tenant-1'`)
	exec(`INSERT INTO calendars (user_id, name, slug) SELECT id, 'Projects', 'projects' FROM users WHERE oauth_subject IN ('bound-tenant-2', 'bound-tenant-3')`)

	var seeded sameNamedCalendarTenants
	if err := pool.QueryRowContext(ctx, `SELECT id FROM users WHERE oauth_subject = 'bound-tenant-0'`).Scan(&seeded.reader); err != nil {
		tb.Fatalf("read the reader: %v", err)
	}
	seeded.ownDefault, seeded.ownTeam = calendarOf(0, ""), calendarOf(0, "team")
	seeded.travel, seeded.projectsGranted, seeded.projectsEvent = calendarOf(1, "travel"), calendarOf(2, "projects"), calendarOf(3, "projects")
	seeded.sharedDefault = calendarOf(4, "")

	reader, unslashed := fmt.Sprintf("/dav/principals/%d/", seeded.reader), fmt.Sprintf("/dav/principals/%d", seeded.reader)
	var eventPath string
	if err := pool.QueryRowContext(ctx, `INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag) VALUES ($1, 'shared-event', 'shared-event.ics', $2, 'etag-shared') RETURNING object_acl_path`,
		seeded.projectsEvent, postgresCalendarObject("shared-event", "shared-event")).Scan(&eventPath); err != nil {
		tb.Fatalf("seed the shared event: %v", err)
	}
	entry := `INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order) VALUES ($1, $2, $3, $4, $5)`
	exec(entry, calendarPath(seeded.travel), reader, true, "read", 0)
	exec(entry, calendarPath(seeded.projectsGranted), unslashed, true, "write", 0)
	exec(entry, eventPath, reader, true, "read", 0)
	exec(entry, calendarPath(seeded.sharedDefault), "DAV:all", true, "read", 0)
	refusing := calendarOf(5, "team")
	exec(entry, calendarPath(refusing), reader, false, "all", 0)
	exec(entry, calendarPath(refusing), reader, true, "read", 1)
	exec(`ANALYZE`)
	return seeded
}

// aclEntriesScanLoops runs query under EXPLAIN ANALYZE and sums how often its
// plan scanned acl_entries: once per evaluation of each access predicate
// reading it, whatever access path the planner chose.
func aclEntriesScanLoops(tb testing.TB, pool *sql.DB, query string, args ...any) int {
	tb.Helper()
	var plan []byte
	if err := pool.QueryRowContext(context.Background(), `EXPLAIN (ANALYZE, FORMAT JSON) `+query, args...).Scan(&plan); err != nil {
		tb.Fatalf("explain: %v", err)
	}
	type node struct {
		Relation string  `json:"Relation Name"`
		Loops    float64 `json:"Actual Loops"`
		Plans    []node  `json:"Plans"`
	}
	var explained []struct {
		Plan node `json:"Plan"`
	}
	if err := json.Unmarshal(plan, &explained); err != nil {
		tb.Fatalf("decode the plan: %v", err)
	}
	var loops func(n node) int
	loops = func(n node) int {
		total := 0
		if n.Relation == "acl_entries" {
			total += int(n.Loops)
		}
		for _, child := range n.Plans {
			total += loops(child)
		}
		return total
	}
	return loops(explained[0].Plan)
}

// TestPostgres_BoundCalendarCandidatesReadACLEntriesOnlyForCandidates checks
// that resolving a segment every tenant has a calendar of evaluates the access
// predicates only for the calendars the reader owns or a grant entry naming
// them is stored at, not once per tenant.
func TestPostgres_BoundCalendarCandidatesReadACLEntriesOnlyForCandidates(t *testing.T) {
	const tenants = 300
	pool := newPostgresPool(t)
	seeded := seedSameNamedCalendarTenants(t, pool, tenants)
	for _, segment := range []string{"Default", "TEAM"} {
		loops := aclEntriesScanLoops(t, pool, boundCalendarCandidatesQuery, seeded.reader, segment, strings.ToLower(segment))
		if loops >= tenants {
			t.Errorf("segment %q: acl_entries scanned %d times among %d tenants' calendars of that segment; want it independent of the tenant count", segment, loops, tenants)
		}
	}
}

// TestPostgres_WriteRelyingOnACalendarSegmentAmongSameNamedTenantCalendars
// checks through a write relying on a URL binding that a segment every tenant
// has a calendar of names the reader's own one, one shared with them, none,
// or none for naming two shared ones alike, exactly as before: the write
// commits for the calendar the segment names and fails with
// ErrLockTokenWithdrawn for any other.
func TestPostgres_WriteRelyingOnACalendarSegmentAmongSameNamedTenantCalendars(t *testing.T) {
	ctx := context.Background()
	pool := newPostgresPool(t)
	s := New(pool)
	seeded := seedSameNamedCalendarTenants(t, pool, 20)
	for _, tc := range []struct {
		segment          string
		named, notNamed  int64
		describeExpected string
	}{
		{segment: "Default", named: seeded.ownDefault, notNamed: seeded.sharedDefault, describeExpected: "own calendar by name over a shared one"},
		{segment: "TEAM", named: seeded.ownTeam, notNamed: 0, describeExpected: "own calendar by lowercased slug"},
		{segment: "TRAVEL", named: seeded.travel, notNamed: 0, describeExpected: "shared calendar by lowercased slug"},
		{segment: "Travel", named: seeded.travel, notNamed: seeded.ownTeam, describeExpected: "shared calendar by name"},
		{segment: "projects", named: 0, notNamed: seeded.projectsGranted, describeExpected: "none: two shared calendars of that slug"},
		{segment: "Projects", named: 0, notNamed: seeded.projectsEvent, describeExpected: "none: two shared calendars of that name"},
		{segment: "nothing", named: 0, notNamed: seeded.ownDefault, describeExpected: "none"},
	} {
		t.Run(tc.segment, func(t *testing.T) {
			write := func(collectionID int64) error {
				binding := URLBinding{Kind: CollectionKindCalendar, UserID: seeded.reader, Segment: tc.segment, CollectionID: collectionID}
				probe := calendarPath(seeded.ownTeam) + "/probe.ics"
				requirement := []LockPrecondition{{ResourcePath: probe, ReadOnly: true, Binding: &binding}}
				return s.SetACLAndState(ctx, probe, []ACLEntry{{PrincipalHref: "/dav/principals/0", IsGrant: true, Privilege: "read"}}, ACLResourceExpectation{}, requirement)
			}
			if err := write(tc.named); err != nil {
				t.Fatalf("write relying on the segment naming %d (%s) = %v, want it committed", tc.named, tc.describeExpected, err)
			}
			if err := write(tc.notNamed); !errors.Is(err, ErrLockTokenWithdrawn) {
				t.Fatalf("write relying on the segment naming %d = %v, want ErrLockTokenWithdrawn; it names %s", tc.notNamed, err, tc.describeExpected)
			}
		})
	}
}
