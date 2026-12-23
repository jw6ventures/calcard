package store

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/lib/pq"
)

// deadPropertySummary spells properties as "<path digit><local>=<value>"
// in the order given, checking each is complete.
func deadPropertySummary(t *testing.T, ns string, properties []DeadProperty) string {
	t.Helper()
	var b strings.Builder
	for _, property := range properties {
		if property.NamespaceURI != ns || property.CreatedAt.IsZero() {
			t.Fatalf("property %+v", property)
		}
		b.WriteString(property.ResourcePath[len(property.ResourcePath)-1:] + property.LocalName + "=" + property.InnerXML + " ")
	}
	return strings.TrimSpace(b.String())
}

// A selective dead-property read returns only the named properties, in path
// order, and holds a page to the byte cap by each row's transferred size --
// its path, name and value octets and the per-row overhead: it stops at the
// first property that would take the total past the cap -- the first
// included -- and reports that it left properties out, and the size of the
// first one it left out.
func TestPostgres_ListByResourcesSelectedFiltersAndCaps(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	const ns = "urn:example:"
	// resource names the collections the test writes: paths of one length,
	// each ending in the digit deadPropertySummary spells it by.
	collection := uniqueDAVCollectionPath("/dav/calendars")
	resource := func(n string) string { return collection + n }
	apply := func(path string, values map[string]string) {
		t.Helper()
		var mutations []DeadPropertyMutation
		for local, value := range values {
			mutations = append(mutations, DeadPropertyMutation{NamespaceURI: ns, LocalName: local, InnerXML: value})
		}
		if err := s.DeadProperties.Apply(ctx, path, mutations); err != nil {
			t.Fatal(err)
		}
	}
	apply(resource("1"), map[string]string{"a": "1111", "b": "22", "c": "333"})
	apply(resource("2"), map[string]string{"a": "44", "b": strings.Repeat("5", 100)})
	apply(resource("3"), map[string]string{"a": "unrequested path"})
	paths := []string{resource("2"), resource("1"), resource("2")}
	// size is what a read charges a one-letter property of these paths.
	size := func(value string) int {
		return DeadPropertyReadSize(DeadProperty{ResourcePath: resource("1"), NamespaceURI: ns, LocalName: "a", InnerXML: value})
	}
	long := strings.Repeat("5", 100)
	for _, tc := range []struct {
		name      string
		names     []QName
		maxBytes  int
		want      string
		truncated bool
		nextSize  int
	}{
		{"every property, no cap", nil, 0, "2a=44 2b=" + strings.Repeat("5", 100) + " 1a=1111 1b=22 1c=333", false, -1},
		// PostgreSQL types a parameter from its first use; the cap an
		// unlimited multistatus ceiling is carried as must bind as bigint.
		{"every property, unlimited cap", nil, math.MaxInt, "2a=44 2b=" + strings.Repeat("5", 100) + " 1a=1111 1b=22 1c=333", false, -1},
		{"named properties only", []QName{{ns, "a"}, {ns, "c"}, {"urn:other:", "b"}}, 0, "2a=44 1a=1111 1c=333", false, -1},
		{"no names selects nothing", []QName{}, 0, "", false, -1},
		// Path order: 2a, then 2b would pass the cap.
		{"capped in path order", nil, size("44") + size(long) - 1, "2a=44", true, size(long)},
		// 2a, then 1a, 1c fit; nothing is left out.
		{"named under a cap they fit", []QName{{ns, "a"}, {ns, "c"}}, size("44") + size("1111") + size("333"), "2a=44 1a=1111 1c=333", false, -1},
		{"named past the cap", []QName{{ns, "a"}, {ns, "c"}}, size("44") + size("1111") + size("333") - 1, "2a=44 1a=1111", true, size("333")},
		{"first value past the cap", []QName{{ns, "b"}}, 1, "", true, size(long)},
	} {
		page, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, tc.names, nil, tc.maxBytes)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := deadPropertySummary(t, ns, page.Properties); got != tc.want || page.Truncated != tc.truncated || page.NextSize != tc.nextSize {
			t.Errorf("%s = %q truncated=%v next=%d; want %q truncated=%v next=%d", tc.name, got, page.Truncated, page.NextSize, tc.want, tc.truncated, tc.nextSize)
		}
	}

	// A read after a property continues where a capped read stopped, capped
	// afresh, and the reads together are the uncapped read.
	var pages []string
	var after *DeadProperty
	for range 10 {
		page, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, nil, after, size("22")+size("333"))
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Properties) == 0 {
			// The next property alone passes the cap: read it on its own.
			if !page.Truncated {
				break
			}
			page, err = s.DeadProperties.ListByResourcesSelected(ctx, paths, nil, after, page.NextSize)
			if err != nil || len(page.Properties) == 0 {
				t.Fatalf("read of the next %d-octet property = %+v, %v", page.NextSize, page, err)
			}
		}
		pages = append(pages, deadPropertySummary(t, ns, page.Properties))
		last := page.Properties[len(page.Properties)-1]
		after = &last
		if !page.Truncated {
			break
		}
	}
	if got, want := strings.Join(pages, " | "), "2a=44 | 2b="+strings.Repeat("5", 100)+" | 1a=1111 | 1b=22 1c=333"; got != want {
		t.Fatalf("paged reads = %q, want %q", got, want)
	}
	if _, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, nil, &DeadProperty{ResourcePath: resource("9")}, 0); err == nil {
		t.Fatal("a cursor on a path not read was accepted")
	}

	// A value grown since the caller last looked is capped by its new size.
	apply(resource("2"), map[string]string{"a": strings.Repeat("4", 60)})
	grown := size(strings.Repeat("4", 60))
	if page, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, []QName{{ns, "a"}}, nil, grown-1); err != nil || len(page.Properties) != 0 || !page.Truncated || page.NextSize != grown {
		t.Fatalf("grown value under the cap = %+v, %v; want nothing, truncated at a %d-octet row", page, err, grown)
	}
}

// DAV:propname sends names alone, so the names read returns every stored
// property of the paths, in path order, with no value, each sized by its
// path and name alone however large the value it stores.
func TestPostgres_ListNamesByResourcesReadsNoValues(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	const ns = "urn:example:"
	collection := uniqueDAVCollectionPath("/dav/calendars")
	resource := func(n string) string { return collection + n }
	for path, locals := range map[string][]string{resource("1"): {"b", "a"}, resource("2"): {"a"}, resource("3"): {"unread"}} {
		var mutations []DeadPropertyMutation
		for _, local := range locals {
			mutations = append(mutations, DeadPropertyMutation{NamespaceURI: ns, LocalName: local, InnerXML: strings.Repeat("v", 1<<20)})
		}
		if err := s.DeadProperties.Apply(ctx, path, mutations); err != nil {
			t.Fatal(err)
		}
	}
	paths := []string{resource("1"), resource("2"), resource("9")}
	page, err := s.DeadProperties.ListNamesByResources(ctx, paths, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := deadPropertySummary(t, ns, page.Properties); got != "1a= 1b= 2a=" || page.Truncated {
		t.Fatalf("names read = %q truncated=%v, want \"1a= 1b= 2a=\" (no values)", got, page.Truncated)
	}
	nameSize := DeadPropertyReadSize(DeadProperty{ResourcePath: resource("1"), NamespaceURI: ns, LocalName: "a"})
	page, err = s.DeadProperties.ListNamesByResources(ctx, paths, nil, 2*nameSize)
	if err != nil {
		t.Fatal(err)
	}
	if got := deadPropertySummary(t, ns, page.Properties); got != "1a= 1b=" || !page.Truncated || page.NextSize != nameSize {
		t.Fatalf("names under a two-name cap = %q truncated=%v next=%d, want \"1a= 1b=\" truncated at %d", got, page.Truncated, page.NextSize, nameSize)
	}
}

// A resource written before the per-resource quotas may store far more
// properties than they allow, and is read a page at a time. A page late in
// such a resource starts at its cursor in the primary key rather than reading
// again every property the pages before it returned, whether PostgreSQL plans
// the read for its arguments or generically.
func TestPostgres_LateDeadPropertyPageSkipsEarlierProperties(t *testing.T) {
	pool := newPostgresPool(t)
	ctx := context.Background()
	const (
		ns        = "urn:example:"
		cursor    = "049000"
		wantFirst = 49001
	)
	collection := uniqueDAVCollectionPath("/dav/calendars")
	paths := []string{collection + "1", collection + "2", collection + "3"}
	legacy := paths[1]
	if _, err := pool.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT p.path, $2, lpad(n::text, 6, '0'), 'v'
FROM unnest($1::text[]) AS p(path), generate_series(1, 50000) n
WHERE p.path = $3 OR n <= 1000`, pq.Array(paths), ns, legacy); err != nil {
		t.Fatalf("seed properties: %v", err)
	}
	if _, err := pool.ExecContext(ctx, `ANALYZE dav_dead_properties`); err != nil {
		t.Fatal(err)
	}

	after := &DeadProperty{ResourcePath: legacy, NamespaceURI: ns, LocalName: cursor}
	page, err := New(pool).DeadProperties.ListByResourcesSelected(ctx, paths, nil, after, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Properties) != DeadPropertyPageRows || !page.Truncated {
		t.Fatalf("late page = %d properties truncated=%v, want %d truncated", len(page.Properties), page.Truncated, DeadPropertyPageRows)
	}
	for i, property := range page.Properties {
		if want := fmt.Sprintf("%06d", wantFirst+i); property.ResourcePath != legacy || property.LocalName != want {
			t.Fatalf("late page property %d = %s %s, want %s %s", i, property.ResourcePath, property.LocalName, legacy, want)
		}
	}

	// The cursor's path and the later one each offer a page and its lookahead
	// row, and the rows chosen from those are joined back to the table.
	const maxRowsRead = 3 * (DeadPropertyPageRows + 1)
	assertDeadPropertyPageReads(t, pool, paths, after, maxRowsRead)
}

// Where most resources store a few properties, PostgreSQL expects few of any
// path and would as soon fetch a whole path and sort it as read the primary
// key in order up to a page. Which it prefers turns on how many resources
// there are, how many properties each stores and whether the table has been
// analyzed, so a page is held to its bound across all of them.
func TestPostgres_DeadPropertyPageBoundsLargeResourcesAmongSmallOnes(t *testing.T) {
	const ns = "urn:example:"
	collection := uniqueDAVCollectionPath("/dav/calendars")
	paths := []string{collection + "1", collection + "2", collection + "3"}
	first, large := paths[0], paths[2]
	// Each path offers a page and its lookahead row, and the rows chosen from
	// those are joined back to the table.
	maxRowsRead := (len(paths) + 1) * (DeadPropertyPageRows + 1)
	for _, tc := range []struct {
		name                             string
		resources, propertiesEach, large int
		analyze                          bool
	}{
		{"no small resources", 0, 0, 50000, true},
		{"no small resources, no statistics", 0, 0, 50000, false},
		{"2000 of 3", 2000, 3, 50000, true},
		{"5000 of 3", 5000, 3, 50000, true},
		{"5000 of 3, no statistics", 5000, 3, 50000, false},
		{"20000 of 1", 20000, 1, 50000, true},
		{"20000 of 3", 20000, 3, 50000, true},
		// Paths look all but unique here, which had each row of a page looked
		// up again by its path alone.
		{"8000 of 1, few large", 8000, 1, 1500, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := newPostgresPool(t)
			ctx := context.Background()
			if _, err := pool.ExecContext(ctx, `ALTER TABLE dav_dead_properties SET (autovacuum_enabled = false)`); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT $1 || '/small-' || r, $2, 'p' || n, 'v' FROM generate_series(1, $5::int) r, generate_series(1, $6::int) n
UNION ALL
SELECT p.path, $2, lpad(n::text, 6, '0'), 'v'
FROM unnest($3::text[]) AS p(path), generate_series(1, $7::int) n
WHERE p.path = $4 OR n <= 1000`, collection, ns, pq.Array(paths), large, tc.resources, tc.propertiesEach, tc.large); err != nil {
				t.Fatalf("seed properties: %v", err)
			}
			if tc.analyze {
				if _, err := pool.ExecContext(ctx, `ANALYZE dav_dead_properties`); err != nil {
					t.Fatal(err)
				}
			}
			for _, after := range []*DeadProperty{
				nil,
				{ResourcePath: first, NamespaceURI: ns, LocalName: "000256"},
				{ResourcePath: large, NamespaceURI: ns, LocalName: "000256"},
			} {
				assertDeadPropertyPageReads(t, pool, paths, after, maxRowsRead)
			}
		})
	}
}

// A page over many resources that store a few properties each, as the members
// of most collections do, reads their properties and none of their
// neighbours'.
func TestPostgres_DeadPropertyPageReadsOnlyTheRequestedPaths(t *testing.T) {
	pool := newPostgresPool(t)
	const resources, propertiesEach = 500, 2
	collection := uniqueDAVCollectionPath("/dav/calendars")
	if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT $1 || '/member-' || r, 'urn:example:', 'p' || n, 'v' FROM generate_series(1, 20000) r, generate_series(1, $2::int) n`, collection, propertiesEach); err != nil {
		t.Fatalf("seed properties: %v", err)
	}
	if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
		t.Fatal(err)
	}
	paths := make([]string, resources)
	for i := range paths {
		paths[i] = fmt.Sprintf("%s/member-%d", collection, i+1)
	}
	assertDeadPropertyPageReads(t, pool, paths, nil, resources*propertiesEach+DeadPropertyPageRows+1)
}

// The statements that look a path up by itself find it in an index.
func TestPostgres_DeadPropertiesOfAPathAreReadFromAnIndex(t *testing.T) {
	pool := newPostgresPool(t)
	collection := uniqueDAVCollectionPath("/dav/calendars")
	if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT $1 || '/small-' || r, 'urn:example:', 'p' || n, 'v' FROM generate_series(1, 20000) r, generate_series(1, 3) n`, collection); err != nil {
		t.Fatalf("seed properties: %v", err)
	}
	if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
		t.Fatal(err)
	}
	small := collection + "/small-1"
	for name, statement := range map[string]struct {
		query string
		args  []any
	}{
		"usage":           {`SELECT COUNT(*) FROM dav_dead_properties WHERE resource_path = $1`, []any{small}},
		"delete":          {`DELETE FROM dav_dead_properties WHERE resource_path=$1`, []any{small}},
		"delete of a set": {`DELETE FROM dav_dead_properties WHERE resource_path = ANY($1::text[])`, []any{"{" + small + "}"}},
		"move":            {`UPDATE dav_dead_properties SET resource_path=$1, updated_at=NOW() WHERE resource_path=$2`, []any{small + "-moved", small}},
	} {
		for _, planCacheMode := range []string{"force_custom_plan", "force_generic_plan"} {
			plan, raw := explainPlan(t, pool, planCacheMode, statement.query, statement.args...)
			if _, seqScanned := planReads(plan, ""); len(seqScanned) != 0 {
				t.Errorf("%s (%s) scans %v: %s", name, planCacheMode, seqScanned, raw)
			}
		}
	}
}

// assertDeadPropertyPageReads checks that a page of every property of paths
// after the given one reads at most maxRowsRead stored rows, whether
// PostgreSQL plans it for its arguments or generically.
func assertDeadPropertyPageReads(t *testing.T, pool *sql.DB, paths []string, after *DeadProperty, maxRowsRead int) {
	t.Helper()
	afterOrd, cursor := 0, DeadProperty{}
	if after != nil {
		afterOrd, cursor = slices.Index(paths, after.ResourcePath)+1, *after
	}
	for _, planCacheMode := range []string{"force_custom_plan", "force_generic_plan"} {
		plan, raw := explainPlan(t, pool, planCacheMode, deadPropertyPageQuery,
			"{"+strings.Join(paths, ",")+"}", "{}", "{}", true, 0, afterOrd, cursor.NamespaceURI, cursor.LocalName,
			DeadPropertyPageRows, false, DeadPropertyRowOverhead)
		if read := deadPropertyRowsRead(plan); read == 0 || read > float64(maxRowsRead) {
			t.Errorf("%s: a page after position %d %q read %v stored rows, want at most %d: %s", planCacheMode, afterOrd, cursor.LocalName, read, maxRowsRead, raw)
		}
	}
}

// deadPropertyRowsRead sums the rows plan's scans of dav_dead_properties read,
// those they returned and those they read only to discard.
func deadPropertyRowsRead(plan map[string]any) float64 {
	var read float64
	walkPlan(plan, func(node map[string]any) {
		if node["Relation Name"] != "dav_dead_properties" {
			return
		}
		loops, _ := node["Actual Loops"].(float64)
		for _, count := range []string{"Actual Rows", "Rows Removed by Filter", "Rows Removed by Index Recheck"} {
			rows, _ := node[count].(float64)
			read += rows * loops
		}
	})
	return read
}
