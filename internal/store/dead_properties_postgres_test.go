package store

import (
	"context"
	"strings"
	"testing"
)

// A selective dead-property read returns only the named properties, keyed by
// path, and holds the values it returns to the byte cap by their stored sizes:
// it stops at the first property that would take the total past the cap --
// the first included -- and reports that it left properties out.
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
	summary := func(got map[string][]DeadProperty) string {
		var b strings.Builder
		for _, path := range []string{"/dav/calendars/1", "/dav/calendars/2", "/dav/calendars/3"} {
			for _, property := range got[path] {
				if property.NamespaceURI != ns || property.ResourcePath != path || property.CreatedAt.IsZero() {
					t.Fatalf("property %+v", property)
				}
				b.WriteString(path[len(path)-1:] + property.LocalName + "=" + property.InnerXML + " ")
			}
		}
		return strings.TrimSpace(b.String())
	}
	for _, tc := range []struct {
		name      string
		names     []QName
		maxBytes  int
		want      string
		truncated bool
	}{
		{"every property, no cap", nil, 0, "1a=1111 1b=22 1c=333 2a=44 2b=" + strings.Repeat("5", 100), false},
		{"named properties only", []QName{{ns, "a"}, {ns, "c"}, {"urn:other:", "b"}}, 0, "1a=1111 1c=333 2a=44", false},
		{"no names selects nothing", []QName{}, 0, "", false},
		// Path order: 2a (2), 2b (100) would pass 50.
		{"capped in path order", nil, 50, "2a=44", true},
		// 2a (2), then 1a (4), 1c (3) = 9 fit; nothing is left out.
		{"named under a cap they fit", []QName{{ns, "a"}, {ns, "c"}}, 9, "1a=1111 1c=333 2a=44", false},
		{"named past the cap", []QName{{ns, "a"}, {ns, "c"}}, 8, "1a=1111 2a=44", true},
		{"first value past the cap", []QName{{ns, "b"}}, 1, "", true},
	} {
		got, truncated, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, tc.names, tc.maxBytes)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if summary(got) != tc.want || truncated != tc.truncated {
			t.Errorf("%s = %q truncated=%v; want %q truncated=%v", tc.name, summary(got), truncated, tc.want, tc.truncated)
		}
	}

	// A value grown since the caller last looked is capped by its new size.
	apply("/dav/calendars/2", map[string]string{"a": strings.Repeat("4", 60)})
	if got, truncated, err := s.DeadProperties.ListByResourcesSelected(ctx, paths, []QName{{ns, "a"}}, 50); err != nil || len(got) != 0 || !truncated {
		t.Fatalf("grown value under the cap = %v truncated=%v, %v; want nothing and truncated", got, truncated, err)
	}
}
