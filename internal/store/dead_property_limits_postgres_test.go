package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// A dead-property read is paged by rows as well as octets: however many
// properties a resource stores -- empty ones cost no value octets -- a page
// holds at most DeadPropertyPageRows of them, and reading on from the last
// returns each once, in order. A name read is paged the same way.
func TestPostgres_DeadPropertyReadsArePagedByRows(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	const ns, count = "urn:example:", 600
	path := uniqueDAVCollectionPath("/dav/calendars")
	mutations := make([]DeadPropertyMutation, count)
	for i := range mutations {
		mutations[i] = DeadPropertyMutation{NamespaceURI: ns, LocalName: fmt.Sprintf("p%04d", i)}
	}
	if err := s.DeadProperties.Apply(ctx, path, mutations); err != nil {
		t.Fatal(err)
	}
	for _, read := range []struct {
		name string
		list func(after *DeadProperty) (DeadPropertyPage, error)
	}{
		{"values", func(after *DeadProperty) (DeadPropertyPage, error) {
			return s.DeadProperties.ListByResourcesSelected(ctx, []string{path}, nil, after, 0)
		}},
		{"names", func(after *DeadProperty) (DeadPropertyPage, error) {
			return s.DeadProperties.ListNamesByResources(ctx, []string{path}, after, 0)
		}},
	} {
		var after *DeadProperty
		var got []string
		for pages := 0; ; pages++ {
			if pages > count {
				t.Fatalf("%s: read did not end", read.name)
			}
			page, err := read.list(after)
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Properties) > DeadPropertyPageRows {
				t.Fatalf("%s: page of %d rows, past %d", read.name, len(page.Properties), DeadPropertyPageRows)
			}
			for _, property := range page.Properties {
				got = append(got, property.LocalName)
			}
			if !page.Truncated {
				break
			}
			if len(page.Properties) != DeadPropertyPageRows {
				t.Fatalf("%s: truncated page of %d rows, want a full one of %d", read.name, len(page.Properties), DeadPropertyPageRows)
			}
			if want := DeadPropertyReadSize(DeadProperty{ResourcePath: path, NamespaceURI: ns, LocalName: "p0000"}); page.NextSize != want {
				t.Fatalf("%s: next size = %d, want %d", read.name, page.NextSize, want)
			}
			last := page.Properties[len(page.Properties)-1]
			after = &last
		}
		if len(got) != count || got[0] != "p0000" || got[count-1] != fmt.Sprintf("p%04d", count-1) {
			t.Fatalf("%s: read %d properties (%v ... ), want all %d in order", read.name, len(got), got[:min(len(got), 3)], count)
		}
		for i := 1; i < len(got); i++ {
			if got[i] <= got[i-1] {
				t.Fatalf("%s: %q read after %q", read.name, got[i], got[i-1])
			}
		}
	}
}

// Long names are charged as transferred, so a page capped at two rows' worth
// of long-named empty properties holds two of them and no more, where a cap
// on value octets alone would hold every one.
func TestPostgres_DeadPropertyReadsChargeNames(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	path := uniqueDAVCollectionPath("/dav/calendars")
	ns := "urn:example:" + strings.Repeat("n", 900)
	var mutations []DeadPropertyMutation
	for _, local := range []string{"a", "b", "c"} {
		mutations = append(mutations, DeadPropertyMutation{NamespaceURI: ns, LocalName: local + strings.Repeat("l", 100)})
	}
	if err := s.DeadProperties.Apply(ctx, path, mutations); err != nil {
		t.Fatal(err)
	}
	size := DeadPropertyReadSize(DeadProperty{ResourcePath: path, NamespaceURI: ns, LocalName: mutations[0].LocalName})
	for name, list := range map[string]func() (DeadPropertyPage, error){
		"values": func() (DeadPropertyPage, error) {
			return s.DeadProperties.ListByResourcesSelected(ctx, []string{path}, nil, nil, 2*size)
		},
		"names": func() (DeadPropertyPage, error) {
			return s.DeadProperties.ListNamesByResources(ctx, []string{path}, nil, 2*size)
		},
	} {
		page, err := list()
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Properties) != 2 || !page.Truncated || page.NextSize != size {
			t.Fatalf("%s: page of %d properties truncated=%v next=%d under a %d-octet cap, want 2 truncated at %d", name, len(page.Properties), page.Truncated, page.NextSize, 2*size, size)
		}
	}
}

// deadPropertyCount is how many dead properties path stores.
func deadPropertyCount(t *testing.T, s *Store, path string) int {
	t.Helper()
	properties, err := s.DeadProperties.ListByResources(context.Background(), []string{path})
	if err != nil {
		t.Fatal(err)
	}
	return len(properties)
}

// RFC 4918 §9.2 lets a server refuse a property it lacks the space to
// record. A resource stores at most MaxDeadPropertiesPerResource dead
// properties, named in at most MaxDeadPropertyNameBytes, of at most
// MaxDeadPropertyBytesPerResource together: a write past any of them is
// refused with ErrDeadPropertyQuota and stores nothing, while writes within
// them, replacing a value, and removing are unaffected.
func TestPostgres_DeadPropertyQuotas(t *testing.T) {
	s := newPostgresStore(t)
	ctx := context.Background()
	const ns = "urn:example:"
	set := func(local, value string) DeadPropertyMutation {
		return DeadPropertyMutation{NamespaceURI: ns, LocalName: local, InnerXML: value}
	}

	t.Run("count", func(t *testing.T) {
		path := uniqueDAVCollectionPath("/dav/calendars")
		mutations := make([]DeadPropertyMutation, MaxDeadPropertiesPerResource)
		for i := range mutations {
			mutations[i] = set(fmt.Sprintf("p%04d", i), "")
		}
		if err := s.DeadProperties.Apply(ctx, path, mutations); err != nil {
			t.Fatalf("filling the quota: %v", err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("p0000", "replaced"), set("extra", "")}); !errors.Is(err, ErrDeadPropertyQuota) {
			t.Fatalf("property past the count quota = %v, want ErrDeadPropertyQuota", err)
		}
		properties, err := s.DeadProperties.ListByResourcesSelected(ctx, []string{path}, []QName{{ns, "p0000"}, {ns, "extra"}}, nil, 0)
		if err != nil || len(properties.Properties) != 1 || properties.Properties[0].InnerXML != "" {
			t.Fatalf("after the refused write = %+v, %v; want p0000 unchanged and no extra", properties, err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("p0000", "replaced")}); err != nil {
			t.Fatalf("replacing a value at the quota: %v", err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{{NamespaceURI: ns, LocalName: "p0001", Remove: true}, set("extra", "")}); err != nil {
			t.Fatalf("removing one and adding one at the quota: %v", err)
		}
		if got := deadPropertyCount(t, s, path); got != MaxDeadPropertiesPerResource {
			t.Fatalf("stored %d properties, want %d", got, MaxDeadPropertiesPerResource)
		}
	})

	t.Run("name", func(t *testing.T) {
		path := uniqueDAVCollectionPath("/dav/calendars")
		long := strings.Repeat("l", MaxDeadPropertyNameBytes-len(ns)+1)
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("ok", "v"), set(long, "")}); !errors.Is(err, ErrDeadPropertyQuota) {
			t.Fatalf("name of %d octets = %v, want ErrDeadPropertyQuota", len(ns)+len(long), err)
		}
		if got := deadPropertyCount(t, s, path); got != 0 {
			t.Fatalf("refused write stored %d properties", got)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set(long[1:], "")}); err != nil {
			t.Fatalf("name of exactly %d octets: %v", MaxDeadPropertyNameBytes, err)
		}
	})

	t.Run("bytes", func(t *testing.T) {
		path := uniqueDAVCollectionPath("/dav/calendars")
		half := strings.Repeat("v", MaxDeadPropertyBytesPerResource/2)
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("a", half)}); err != nil {
			t.Fatal(err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("b", half)}); !errors.Is(err, ErrDeadPropertyQuota) {
			t.Fatalf("value past the stored-octet quota = %v, want ErrDeadPropertyQuota", err)
		}
		if got := deadPropertyCount(t, s, path); got != 1 {
			t.Fatalf("stored %d properties after the refused write, want 1", got)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("a", "small"), set("b", half)}); err != nil {
			t.Fatalf("shrinking one value to make room for another: %v", err)
		}
	})

	t.Run("stored before the quota", func(t *testing.T) {
		path := uniqueDAVCollectionPath("/dav/calendars")
		if _, err := s.pool.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name)
SELECT $1, $2, 'p' || lpad(n::text, 4, '0') FROM generate_series(0, $3::int) AS n`, path, ns, MaxDeadPropertiesPerResource); err != nil {
			t.Fatal(err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("p0000", "replaced")}); err != nil {
			t.Fatalf("replacing a value past the quota: %v", err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{set("new", "")}); !errors.Is(err, ErrDeadPropertyQuota) {
			t.Fatalf("adding past a quota already passed = %v, want ErrDeadPropertyQuota", err)
		}
		if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{{NamespaceURI: ns, LocalName: "p0001", Remove: true}}); err != nil {
			t.Fatalf("removing past the quota: %v", err)
		}
	})
}
