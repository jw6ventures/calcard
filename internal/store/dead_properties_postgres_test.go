package store

import (
	"context"
	"math"
	"strings"
	"testing"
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
// order, and holds the values it returns to the byte cap by their stored
// sizes: it stops at the first property that would take the total past the
// cap -- the first included -- and reports that it left properties out, and
// the size of the first one it left out.
func TestPostgres_ListByResourcesSelectedFiltersAndCaps(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	const ns = "urn:example:"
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
	apply("/dav/calendars/1", map[string]string{"a": "1111", "b": "22", "c": "333"})
	apply("/dav/calendars/2", map[string]string{"a": "44", "b": strings.Repeat("5", 100)})
	apply("/dav/calendars/3", map[string]string{"a": "unrequested path"})
	paths := []string{"/dav/calendars/2", "/dav/calendars/1", "/dav/calendars/2"}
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
		// Path order: 2a (2), 2b (100) would pass 50.
		{"capped in path order", nil, 50, "2a=44", true, 100},
		// 2a (2), then 1a (4), 1c (3) = 9 fit; nothing is left out.
		{"named under a cap they fit", []QName{{ns, "a"}, {ns, "c"}}, 9, "2a=44 1a=1111 1c=333", false, -1},
		{"named past the cap", []QName{{ns, "a"}, {ns, "c"}}, 8, "2a=44 1a=1111", true, 3},
		{"first value past the cap", []QName{{ns, "b"}}, 1, "", true, 100},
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
		page, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, nil, after, 5)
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
	if _, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, nil, &DeadProperty{ResourcePath: "/dav/calendars/9"}, 0); err == nil {
		t.Fatal("a cursor on a path not read was accepted")
	}

	// A value grown since the caller last looked is capped by its new size.
	apply("/dav/calendars/2", map[string]string{"a": strings.Repeat("4", 60)})
	if page, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, []QName{{ns, "a"}}, nil, 50); err != nil || len(page.Properties) != 0 || !page.Truncated || page.NextSize != 60 {
		t.Fatalf("grown value under the cap = %+v, %v; want nothing, truncated at a 60-octet property", page, err)
	}
}

// DAV:propname sends names alone, so the names read returns every stored
// property of the paths, keyed by path, with no value.
func TestPostgres_ListNamesByResourcesReadsNoValues(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	const ns = "urn:example:"
	for path, locals := range map[string][]string{"/dav/calendars/1": {"b", "a"}, "/dav/calendars/2": {"a"}, "/dav/calendars/3": {"unread"}} {
		var mutations []DeadPropertyMutation
		for _, local := range locals {
			mutations = append(mutations, DeadPropertyMutation{NamespaceURI: ns, LocalName: local, InnerXML: strings.Repeat("v", 1<<20)})
		}
		if err := s.DeadProperties.Apply(ctx, path, mutations); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.DeadProperties.ListNamesByResources(ctx, []string{"/dav/calendars/1", "/dav/calendars/2", "/dav/calendars/9"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("names read for %d paths, want 2: %+v", len(got), got)
	}
	for path, want := range map[string]string{"/dav/calendars/1": "1a= 1b=", "/dav/calendars/2": "2a="} {
		if summary := deadPropertySummary(t, ns, got[path]); summary != want {
			t.Errorf("names of %s = %q, want %q (no values)", path, summary, want)
		}
	}
}
