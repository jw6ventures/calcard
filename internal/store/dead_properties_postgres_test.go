package store

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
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

// A page within a large resource starts at its cursor however the rest of the
// table is laid out: PostgreSQL's estimate of a path's rows, and so its plan,
// turns on how many other resources there are and how much each stores.
func TestPostgres_DeadPropertyPageStartsAtItsCursorAmongSmallResources(t *testing.T) {
	const ns = "urn:example:"
	collection := uniqueDAVCollectionPath("/dav/calendars")
	paths := []string{collection + "1", collection + "2"}
	large := paths[1]
	for _, layout := range []struct{ resources, propertiesEach int }{
		{2000, 3}, {5000, 3}, {20000, 1}, {20000, 3},
	} {
		t.Run(fmt.Sprintf("%d of %d", layout.resources, layout.propertiesEach), func(t *testing.T) {
			pool := newPostgresPool(t)
			seedDeadProperties(t, pool, collection+"/small-", layout.resources, layout.propertiesEach)
			seedDeadProperties(t, pool, collection, 1, 1)
			if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT $1, $2, lpad(n::text, 6, '0'), 'v' FROM generate_series(1, 50000) n`, large, ns); err != nil {
				t.Fatalf("seed properties: %v", err)
			}
			if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
				t.Fatal(err)
			}
			// The page and its lookahead row, joined back to the table.
			const maxRowsRead = 2 * (DeadPropertyPageRows + 1)
			assertDeadPropertyPageReads(t, pool, paths, &DeadProperty{ResourcePath: large, NamespaceURI: ns, LocalName: "049000"}, maxRowsRead)
		})
	}
}

// A page over every member of a collection reads each member's properties, not
// the whole table for each member. PostgreSQL takes the latter to be cheap
// where the collection is all the table stores and the primary key is still
// the size it was before properties were deleted.
func TestPostgres_DeadPropertyPageOverASmallTableReadsItAFewTimes(t *testing.T) {
	const resources, propertiesEach = 500, 2
	pool := newPostgresPool(t)
	prefix := uniqueDAVCollectionPath("/dav/calendars") + "/member-"
	seedDeadProperties(t, pool, prefix+"deleted-", 20000, 1)
	for _, statement := range []string{`DELETE FROM dav_dead_properties`, `VACUUM dav_dead_properties`} {
		if _, err := pool.ExecContext(context.Background(), statement); err != nil {
			t.Fatal(err)
		}
	}
	seedDeadProperties(t, pool, prefix, resources, propertiesEach)
	if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
		t.Fatal(err)
	}
	paths := make([]string, resources)
	for i := range paths {
		paths[i] = fmt.Sprintf("%s%d", prefix, i+1)
	}
	assertDeadPropertyPageReads(t, pool, paths, nil, 3*resources*propertiesEach)
}

// The statements that look a path up by itself find it in an index.
func TestPostgres_DeadPropertiesOfAPathAreReadFromAnIndex(t *testing.T) {
	pool := newPostgresPool(t)
	collection := uniqueDAVCollectionPath("/dav/calendars")
	seedDeadProperties(t, pool, collection+"/small-", 20000, 3)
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

// seedDeadProperties stores propertiesEach properties on each of resources
// paths, prefix followed by a number from 1.
func seedDeadProperties(t *testing.T, pool *sql.DB, prefix string, resources, propertiesEach int) {
	t.Helper()
	if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT $1 || r, 'urn:example:', 'p' || n, 'v' FROM generate_series(1, $2::int) r, generate_series(1, $3::int) n`, prefix, resources, propertiesEach); err != nil {
		t.Fatalf("seed properties: %v", err)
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
			"{"+strings.Join(paths, ",")+"}", 0, afterOrd, cursor.NamespaceURI, cursor.LocalName,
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

// deadPropertyPageReferenceQuery is the page read deadPropertyPageQuery
// replaced, with the languages added to both. It returns the pages its
// replacement must; only the rows it reads to find them differ.
const deadPropertyPageReferenceQuery = `
WITH paths AS (
	SELECT p.path, MIN(p.ord) AS ord
	FROM unnest($1::text[]) WITH ORDINALITY AS p(path, ord)
	GROUP BY p.path
), candidates AS (
	SELECT p.ord, d.resource_path, d.namespace_uri, d.local_name, d.size
	FROM paths p
	CROSS JOIN LATERAL (
		(
		SELECT d.resource_path, d.namespace_uri, d.local_name,
		       octet_length(d.resource_path)::bigint + octet_length(d.namespace_uri)::bigint + octet_length(d.local_name)::bigint
		       + CASE WHEN $10::boolean THEN 0 ELSE octet_length(d.inner_xml)::bigint + COALESCE(octet_length(d.lang), 0) END + $11::bigint AS size
		FROM dav_dead_properties d
		WHERE d.resource_path = p.path
		  AND ($4::boolean OR (d.namespace_uri, d.local_name) IN (SELECT n.ns, n.local FROM unnest($2::text[], $3::text[]) AS n(ns, local)))
		  AND p.ord = $6::bigint AND (d.namespace_uri, d.local_name) > ($7::text, $8::text)
		ORDER BY d.namespace_uri, d.local_name
		LIMIT $9::bigint + 1)
		UNION ALL
		(
		SELECT d.resource_path, d.namespace_uri, d.local_name,
		       octet_length(d.resource_path)::bigint + octet_length(d.namespace_uri)::bigint + octet_length(d.local_name)::bigint
		       + CASE WHEN $10::boolean THEN 0 ELSE octet_length(d.inner_xml)::bigint + COALESCE(octet_length(d.lang), 0) END + $11::bigint AS size
		FROM dav_dead_properties d
		WHERE d.resource_path = p.path
		  AND ($4::boolean OR (d.namespace_uri, d.local_name) IN (SELECT n.ns, n.local FROM unnest($2::text[], $3::text[]) AS n(ns, local)))
		  AND p.ord > $6::bigint
		ORDER BY d.namespace_uri, d.local_name
		LIMIT $9::bigint + 1)
	) d
	WHERE p.ord >= $6::bigint
	ORDER BY p.ord, d.namespace_uri, d.local_name
	LIMIT $9::bigint + 1
), sized AS (
	SELECT c.*, SUM(c.size) OVER w AS through, ROW_NUMBER() OVER w AS n
	FROM candidates c
	WINDOW w AS (ORDER BY c.ord, c.namespace_uri, c.local_name ROWS UNBOUNDED PRECEDING)
)
SELECT s.resource_path, s.namespace_uri, s.local_name, d.created_at, d.updated_at, s.size,
       (s.n <= $9::bigint AND ($5::bigint <= 0 OR s.through <= $5::bigint)) AS fits,
       CASE WHEN NOT $10::boolean AND s.n <= $9::bigint AND ($5::bigint <= 0 OR s.through <= $5::bigint) THEN d.inner_xml ELSE '' END,
       CASE WHEN NOT $10::boolean AND s.n <= $9::bigint AND ($5::bigint <= 0 OR s.through <= $5::bigint) THEN COALESCE(d.lang, '') ELSE '' END
FROM sized s
JOIN dav_dead_properties d
  ON d.resource_path = s.resource_path AND d.namespace_uri = s.namespace_uri AND d.local_name = s.local_name
WHERE $5::bigint <= 0 OR s.through - s.size <= $5::bigint
ORDER BY s.ord, s.namespace_uri, s.local_name`

// deadPropertyLayout is a table of resources that each store propertiesEach
// properties, beside one storing large of them when large is not zero.
type deadPropertyLayout struct{ resources, propertiesEach, large int }

func (l deadPropertyLayout) String() string {
	return fmt.Sprintf("%d of %d and %d", l.resources, l.propertiesEach, l.large)
}

// seedDeadPropertyLayout stores layout under collection in an analyzed table
// of its own, and returns the paths of its small resources and its large one.
func seedDeadPropertyLayout(t *testing.T, layout deadPropertyLayout) (pool *sql.DB, small []string, large string) {
	t.Helper()
	pool = newPostgresPool(t)
	collection := uniqueDAVCollectionPath("/dav/calendars")
	seedDeadProperties(t, pool, collection+"/small-", layout.resources, layout.propertiesEach)
	small = make([]string, layout.resources)
	for i := range small {
		small[i] = fmt.Sprintf("%s/small-%d", collection, i+1)
	}
	large = collection + "/large"
	if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT $1, 'urn:example:', lpad(n::text, 6, '0'), 'v' FROM generate_series(1, $2::int) n`, large, layout.large); err != nil {
		t.Fatalf("seed large resource: %v", err)
	}
	if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
		t.Fatal(err)
	}
	return pool, small, large
}

// assertDeadPropertyPage checks a page of every property of paths after the
// given one: that it is truncated and holds the properties named, spelled
// "<path> <local name>", and that it reads at most a page and its lookahead
// row for each path from the cursor's on, and once more.
func assertDeadPropertyPage(t *testing.T, pool *sql.DB, paths []string, after *DeadProperty, want []string) {
	t.Helper()
	page, err := New(pool).DeadProperties.ListByResourcesSelected(context.Background(), paths, nil, after, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(page.Properties))
	for i, property := range page.Properties {
		got[i] = property.ResourcePath + " " + property.LocalName
	}
	if !slices.Equal(got, want) || !page.Truncated {
		t.Errorf("page = %v truncated=%v, want %v truncated", got, page.Truncated, want)
	}
	pathsRead := len(paths)
	if after != nil {
		pathsRead -= slices.Index(paths, after.ResourcePath)
	}
	assertDeadPropertyPageReads(t, pool, paths, after, (DeadPropertyPageRows+1)*(pathsRead+1))
}

// largeResourcePage spells the count properties of the large resource
// seedDeadPropertyLayout stores that start at the one numbered first.
func largeResourcePage(large string, first, count int) []string {
	page := make([]string, count)
	for i := range page {
		page[i] = fmt.Sprintf("%s %06d", large, first+i)
	}
	return page
}

// smallResourceProperties spells the properties numbered from first of a small
// resource seedDeadPropertyLayout stores.
func smallResourceProperties(small string, first, propertiesEach int) []string {
	var properties []string
	for n := first; n <= propertiesEach; n++ {
		properties = append(properties, fmt.Sprintf("%s p%d", small, n))
	}
	return properties
}

// A page that reaches a large resource from its start reads no more of it than
// the page can hold, whatever PostgreSQL makes of the other resources: read
// whole and sorted, it would cost every page all of its properties.
func TestPostgres_DeadPropertyPageReadsALargeResourceInPart(t *testing.T) {
	for _, layout := range []deadPropertyLayout{
		{2000, 3, 50000}, {5000, 3, 50000}, {8000, 1, 50000}, {20000, 1, 50000}, {20000, 3, 50000},
	} {
		t.Run(layout.String(), func(t *testing.T) {
			pool, small, large := seedDeadPropertyLayout(t, layout)
			first := smallResourceProperties(small[0], 1, layout.propertiesEach)
			rest := smallResourceProperties(small[0], 2, layout.propertiesEach)
			onto := func(before []string) []string {
				return append(slices.Clone(before), largeResourcePage(large, 1, DeadPropertyPageRows-len(before))...)
			}
			t.Run("first page, large first", func(t *testing.T) {
				assertDeadPropertyPage(t, pool, []string{large, small[0]}, nil, onto(nil))
			})
			t.Run("first page, small first", func(t *testing.T) {
				assertDeadPropertyPage(t, pool, []string{small[0], large}, nil, onto(first))
			})
			t.Run("cursor on an earlier path", func(t *testing.T) {
				after := &DeadProperty{ResourcePath: small[0], NamespaceURI: "urn:example:", LocalName: "p1"}
				assertDeadPropertyPage(t, pool, []string{small[0], large}, after, onto(rest))
			})
		})
	}
}

// Where nearly every resource stores one property, PostgreSQL expects one row of
// any path and takes the index it finds cheapest, whatever order it gives: each
// index that leads with the path has to give a page of it in order.
func TestPostgres_DeadPropertyPageIsReadInOrderFromEitherIndex(t *testing.T) {
	for _, layout := range []deadPropertyLayout{{1000, 1, 600}, {7000, 1, 2000}, {9000, 1, 2000}} {
		t.Run(layout.String(), func(t *testing.T) {
			pool, _, large := seedDeadPropertyLayout(t, layout)
			assertDeadPropertyPage(t, pool, []string{large}, nil, largeResourcePage(large, 1, DeadPropertyPageRows))
		})
	}
}

// The table is read in one pass only where it cannot hold more rows than a page
// may read, however short their paths, names and values are.
func TestPostgres_DeadPropertyPageOverCompactRowsStaysWithinItsBound(t *testing.T) {
	pool := newPostgresPool(t)
	const path = "/dav/"
	if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name)
SELECT $1, 'x:y', lpad(n::text, 3, '0') FROM generate_series(1, 540) n`, path); err != nil {
		t.Fatalf("seed properties: %v", err)
	}
	if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
		t.Fatal(err)
	}
	want := make([]string, DeadPropertyPageRows)
	for i := range want {
		want[i] = fmt.Sprintf("%s %03d", path, i+1)
	}
	assertDeadPropertyPage(t, pool, []string{path}, nil, want)
	// Paths that store nothing do not have the table read again for each.
	assertDeadPropertyPage(t, pool, []string{path, "/dav/2/", "/dav/3/"}, nil, want)
}

// The rows of a page are each fetched once: looked up again by path alone, as
// PostgreSQL does where nearly every resource stores one property, each would
// cost all the properties of its resource.
func TestPostgres_DeadPropertyPageFetchesEachRowOnce(t *testing.T) {
	for _, layout := range []deadPropertyLayout{{20000, 1, 1000}, {20000, 1, 10000}} {
		t.Run(layout.String(), func(t *testing.T) {
			pool, small, large := seedDeadPropertyLayout(t, layout)
			paths := []string{small[0], large}
			t.Run("first page", func(t *testing.T) {
				want := append(smallResourceProperties(small[0], 1, 1), largeResourcePage(large, 1, DeadPropertyPageRows-1)...)
				assertDeadPropertyPage(t, pool, paths, nil, want)
			})
			t.Run("cursor inside the large resource", func(t *testing.T) {
				after := &DeadProperty{ResourcePath: large, NamespaceURI: "urn:example:", LocalName: "000500"}
				assertDeadPropertyPage(t, pool, paths, after, largeResourcePage(large, 501, DeadPropertyPageRows))
			})
		})
	}
}

// A page over every member of a small collection, all the table stores, reads
// the table a few times at most, not once for every member.
func TestPostgres_DeadPropertyPageOverASmallCollectionReadsItAFewTimes(t *testing.T) {
	for _, layout := range []deadPropertyLayout{
		{200, 1, 0}, {200, 2, 0}, {500, 1, 0}, {500, 2, 0}, {600, 2, 0}, {2000, 3, 0},
	} {
		t.Run(layout.String(), func(t *testing.T) {
			pool, small, _ := seedDeadPropertyLayout(t, layout)
			assertDeadPropertyPageReads(t, pool, small, nil, 3*layout.resources*layout.propertiesEach)
		})
	}
}

// The page read returns what the one it replaced did, row for row, whatever it
// is asked for: from a table small enough to read in one pass and from a larger
// one, planned for its arguments and generically.
func TestPostgres_DeadPropertyPagesMatchTheReferenceRead(t *testing.T) {
	const readsPerTable = 150
	for _, table := range []struct {
		name                   string
		otherResources         int
		maxProperties, maxPath int
	}{
		{"one pass", 0, 12, 12},
		{"index", 5000, 700, 8},
	} {
		t.Run(table.name, func(t *testing.T) {
			random := rand.New(rand.NewPCG(52, uint64(table.otherResources)))
			pool := newPostgresPool(t)
			collection := uniqueDAVCollectionPath("/dav/calendars")
			seedDeadProperties(t, pool, collection+"/other-", table.otherResources, 1)
			paths := make([]string, table.maxPath)
			for i := range paths {
				paths[i] = fmt.Sprintf("%s/member-%d", collection, i)
				// The last path stores nothing.
				if i < len(paths)-1 {
					seedRandomDeadProperties(t, pool, random, paths[i], 1+random.IntN(table.maxProperties))
				}
			}
			if _, err := pool.ExecContext(context.Background(), `ANALYZE dav_dead_properties`); err != nil {
				t.Fatal(err)
			}
			for range readsPerTable {
				assertMatchesReferenceRead(t, pool, randomDeadPropertyRead(random, paths))
				if t.Failed() {
					return
				}
			}
		})
	}
}

var (
	randomDeadPropertyNamespaces = []string{"", "urn:a", "urn:B", "urn:b:"}
	randomDeadPropertyLangs      = []string{"", "de", "zh-Hant-TW"}
	randomDeadPropertyLocals     = []string{"p", "P", "p-", "\u00e9", "_p"}
)

func randomDeadPropertyName(random *rand.Rand, maxNumber int) QName {
	return QName{
		NamespaceURI: randomDeadPropertyNamespaces[random.IntN(len(randomDeadPropertyNamespaces))],
		LocalName:    fmt.Sprintf("%s%d", randomDeadPropertyLocals[random.IntN(len(randomDeadPropertyLocals))], random.IntN(maxNumber)),
	}
}

// seedRandomDeadProperties stores up to count properties on path, some with a
// value too large to be stored in its row and most with a language.
func seedRandomDeadProperties(t *testing.T, pool *sql.DB, random *rand.Rand, path string, count int) {
	t.Helper()
	var namespaces, locals, values, langs []string
	for range count {
		name := randomDeadPropertyName(random, count)
		value := strings.Repeat("v", random.IntN(40))
		if random.IntN(20) == 0 {
			value = fmt.Sprintf("%x", random.Perm(3000))
		}
		namespaces, locals, values = append(namespaces, name.NamespaceURI), append(locals, name.LocalName), append(values, value)
		langs = append(langs, randomDeadPropertyLangs[random.IntN(len(randomDeadPropertyLangs))])
	}
	if _, err := pool.ExecContext(context.Background(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang, created_at, updated_at)
SELECT $1, ns, local, value, NULLIF(lang, ''), NOW() - n * INTERVAL '1 minute', NOW() - n * INTERVAL '1 second'
FROM unnest($2::text[], $3::text[], $4::text[], $5::text[]) WITH ORDINALITY AS v(ns, local, value, lang, n)
ON CONFLICT DO NOTHING`, path, pq.Array(namespaces), pq.Array(locals), pq.Array(values), pq.Array(langs)); err != nil {
		t.Fatalf("seed properties: %v", err)
	}
}

// deadPropertyRead is what a caller asks listPage for.
type deadPropertyRead struct {
	paths     []string
	names     []QName
	after     *DeadProperty
	maxBytes  int
	namesOnly bool
}

// randomDeadPropertyRead asks for some of paths, which may repeat, as an
// all-property, named or names-only read.
func randomDeadPropertyRead(random *rand.Rand, paths []string) deadPropertyRead {
	read := deadPropertyRead{}
	for range 1 + random.IntN(len(paths)) {
		read.paths = append(read.paths, paths[random.IntN(len(paths))])
	}
	switch random.IntN(3) {
	case 0:
		read.namesOnly = true
	case 1:
		for range 1 + random.IntN(60) {
			read.names = append(read.names, randomDeadPropertyName(random, 12))
		}
	}
	if random.IntN(2) == 0 {
		name := randomDeadPropertyName(random, 100)
		read.after = &DeadProperty{ResourcePath: read.paths[random.IntN(len(read.paths))], NamespaceURI: name.NamespaceURI, LocalName: name.LocalName}
	}
	switch random.IntN(4) {
	case 0:
		read.maxBytes = 1 + random.IntN(1000)
	case 1:
		read.maxBytes = 1 + random.IntN(60000)
	case 2:
		read.maxBytes = -1
	}
	return read
}

// assertMatchesReferenceRead checks that the store answers read with the page
// the reference query gives, and that every column of every row the two queries
// return, the lookahead row's among them, is the same.
func assertMatchesReferenceRead(t *testing.T, pool *sql.DB, read deadPropertyRead) {
	t.Helper()
	ctx := context.Background()
	namespaces, locals := make([]string, len(read.names)), make([]string, len(read.names))
	for i, name := range read.names {
		namespaces[i], locals[i] = name.NamespaceURI, name.LocalName
	}
	afterOrd, cursor := 0, DeadProperty{}
	if read.after != nil {
		afterOrd, cursor = slices.Index(read.paths, read.after.ResourcePath)+1, *read.after
	}
	maxBytes := max(read.maxBytes, 0)
	reference := func(q interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}) *sql.Rows {
		rows, err := q.QueryContext(ctx, deadPropertyPageReferenceQuery, pq.Array(read.paths), pq.Array(namespaces), pq.Array(locals), read.names == nil,
			maxBytes, afterOrd, cursor.NamespaceURI, cursor.LocalName, DeadPropertyPageRows, read.namesOnly, DeadPropertyRowOverhead)
		if err != nil {
			t.Fatalf("reference read: %v", err)
		}
		return rows
	}

	rows := reference(pool)
	want, err := scanDeadPropertyPage(rows)
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	repo := New(pool).DeadProperties
	var got DeadPropertyPage
	if read.namesOnly {
		got, err = repo.ListNamesByResources(ctx, read.paths, read.after, read.maxBytes)
	} else {
		got, err = repo.ListByResourcesSelected(ctx, read.paths, read.names, read.after, read.maxBytes)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%+v: page = %+v, want %+v", read, got, want)
	}

	query := deadPropertyPageQuery
	args := []any{pq.Array(read.paths), maxBytes, afterOrd, cursor.NamespaceURI, cursor.LocalName, DeadPropertyPageRows, read.namesOnly, DeadPropertyRowOverhead}
	if read.names != nil {
		query, args = deadPropertyNamedPageQuery, append(args, pq.Array(namespaces), pq.Array(locals))
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	wantRows := rowTexts(t, reference(conn))
	for _, planCacheMode := range []string{"force_custom_plan", "force_generic_plan"} {
		if _, err := conn.ExecContext(ctx, `SET plan_cache_mode = `+planCacheMode); err != nil {
			t.Fatal(err)
		}
		rows, err := conn.QueryContext(ctx, query, args...)
		if err != nil {
			t.Fatal(err)
		}
		if gotRows := rowTexts(t, rows); !slices.Equal(gotRows, wantRows) {
			t.Errorf("%s: %+v: rows = %q, want %q", planCacheMode, read, gotRows, wantRows)
		}
	}
}

// rowTexts spells every column of rows, and closes them.
func rowTexts(t *testing.T, rows *sql.Rows) []string {
	t.Helper()
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for rows.Next() {
		values := make([]string, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			t.Fatal(err)
		}
		texts = append(texts, fmt.Sprintf("%q", values))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return texts
}
