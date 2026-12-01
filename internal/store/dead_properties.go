package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/lib/pq"
)

// Bounds on the dead properties (RFC 4918 §4.2) a resource stores and on one
// read of them. RFC 4918 §9.2 lets PROPPATCH refuse a property the server
// lacks the space to record with 507 (Insufficient Storage); these are that
// space. A read is paged by rows and by transferred octets, so however many
// properties a resource stores -- quotas postdate data written before them
// -- one read holds at most a page of them.
const (
	// DeadPropertyPageRows is the most rows one paged read returns.
	DeadPropertyPageRows = 256
	// DeadPropertyRowOverhead is what a paged read charges each row beyond
	// its text columns: the timestamps and the row's framing on the wire.
	// It keeps a run of empty properties with short names from costing
	// nothing.
	DeadPropertyRowOverhead = 64
	// MaxDeadPropertiesPerResource is the most dead properties one resource
	// may store.
	MaxDeadPropertiesPerResource = 1000
	// MaxDeadPropertyNameBytes bounds a dead property's name: the octets of
	// its namespace URI and local name together. The primary key indexes
	// both, beside the resource path, and a B-tree entry must fit in a third
	// of a page.
	MaxDeadPropertyNameBytes = 1024
	// MaxDeadPropertyBytesPerResource bounds what one resource's dead
	// properties store together: every property's name and value octets
	// (DeadPropertyStoredSize).
	MaxDeadPropertyBytesPerResource = 10 << 20
)

// ErrDeadPropertyQuota reports a write that would take a resource's dead
// properties past MaxDeadPropertiesPerResource or
// MaxDeadPropertyBytesPerResource, or set a property whose name is longer
// than MaxDeadPropertyNameBytes. The write is refused whole.
var ErrDeadPropertyQuota = errors.New("dead property quota exceeded")

// DeadPropertyStoredSize is what a property counts against
// MaxDeadPropertyBytesPerResource: its name and value octets.
func DeadPropertyStoredSize(namespaceURI, localName, innerXML string) int {
	return len(namespaceURI) + len(localName) + len(innerXML)
}

// DeadPropertyReadSize is what a paged read charges a property it returns:
// the octets of its resource path, name and value as returned (empty from a
// names-only read), and DeadPropertyRowOverhead.
func DeadPropertyReadSize(property DeadProperty) int {
	return len(property.ResourcePath) + len(property.NamespaceURI) + len(property.LocalName) + len(property.InnerXML) + DeadPropertyRowOverhead
}

type deadPropertyRepo struct {
	pool dbPool
}

func (r *deadPropertyRepo) ListByResources(ctx context.Context, resourcePaths []string) ([]DeadProperty, error) {
	if len(resourcePaths) == 0 {
		return []DeadProperty{}, nil
	}
	const q = `
SELECT resource_path, namespace_uri, local_name, inner_xml, created_at, updated_at
FROM dav_dead_properties
WHERE resource_path = ANY($1)
ORDER BY resource_path, namespace_uri, local_name`
	defer observeDB(ctx, "dead_properties.list_by_resources")()
	rows, err := r.pool.QueryContext(ctx, q, pq.Array(resourcePaths))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []DeadProperty
	for rows.Next() {
		var property DeadProperty
		if err := rows.Scan(
			&property.ResourcePath,
			&property.NamespaceURI,
			&property.LocalName,
			&property.InnerXML,
			&property.CreatedAt,
			&property.UpdatedAt,
		); err != nil {
			return nil, err
		}
		result = append(result, property)
	}
	return result, rows.Err()
}

// deadPropertyPageQuery reads a page of the dead properties of the paths in
// $1 whose (namespace, local name) pair is one of $2 and $3 zipped, or every
// one when $4 is set, in order of their path's first position in $1, then
// namespace and local name, starting after the property at position $6 (0:
// from the first) named $7 and $8. Each row is sized as DeadPropertyReadSize
// sizes it -- path, name and, unless $10 reads names alone, value octets,
// plus $11 -- and a row is returned whole while it is among the first $9 and
// the running total of sizes stays within $5 (no byte cap when $5 <= 0). One
// more row is then returned without its value but with its size, marking the
// read as truncated, and the rest are not read.
//
// Each path's rows are taken from the primary key in key order, at most $9
// + 1 of them, so a page costs the database no more than that many rows a
// path however many a resource stores. Sizes come from the stored values'
// headers, and values are fetched by joining the chosen rows back to the
// table, so no value is carried through the windows that size and count
// them.
//
// Every comparison with $5, $6 and $9 casts them to bigint: PostgreSQL types
// a parameter from its first use, and a bare `$5 <= 0` would make it int4,
// so the math.MaxInt an unlimited multistatus ceiling is carried as would
// fail to bind.
const deadPropertyPageQuery = `
WITH paths AS (
	SELECT p.path, MIN(p.ord) AS ord
	FROM unnest($1::text[]) WITH ORDINALITY AS p(path, ord)
	GROUP BY p.path
), candidates AS (
	SELECT p.ord, d.resource_path, d.namespace_uri, d.local_name, d.size
	FROM paths p
	CROSS JOIN LATERAL (
		SELECT d.resource_path, d.namespace_uri, d.local_name,
		       octet_length(d.resource_path)::bigint + octet_length(d.namespace_uri)::bigint + octet_length(d.local_name)::bigint
		       + CASE WHEN $10::boolean THEN 0 ELSE octet_length(d.inner_xml)::bigint END + $11::bigint AS size
		FROM dav_dead_properties d
		WHERE d.resource_path = p.path
		  AND ($4::boolean OR (d.namespace_uri, d.local_name) IN (SELECT n.ns, n.local FROM unnest($2::text[], $3::text[]) AS n(ns, local)))
		  AND (p.ord > $6::bigint OR (d.namespace_uri, d.local_name) > ($7::text, $8::text))
		ORDER BY d.namespace_uri, d.local_name
		LIMIT $9::bigint + 1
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
       CASE WHEN NOT $10::boolean AND s.n <= $9::bigint AND ($5::bigint <= 0 OR s.through <= $5::bigint) THEN d.inner_xml ELSE '' END
FROM sized s
JOIN dav_dead_properties d
  ON d.resource_path = s.resource_path AND d.namespace_uri = s.namespace_uri AND d.local_name = s.local_name
WHERE $5::bigint <= 0 OR s.through - s.size <= $5::bigint
ORDER BY s.ord, s.namespace_uri, s.local_name`

// ListByResourcesSelected reads a page of the dead properties of the
// resources at paths that names selects (all of them when names is nil), in
// path order, then namespace and local name, starting after the property
// after when it is set: at most DeadPropertyPageRows of them, and, when
// maxBytes is positive, at most maxBytes of DeadPropertyReadSize.
func (r *deadPropertyRepo) ListByResourcesSelected(ctx context.Context, paths []string, names []QName, after *DeadProperty, maxBytes int) (DeadPropertyPage, error) {
	defer observeDB(ctx, "dead_properties.list_by_resources_selected")()
	return r.listPage(ctx, paths, names, after, maxBytes, false)
}

// ListNamesByResources is ListByResourcesSelected over every property of
// paths, reading names alone: inner_xml is never returned, so a resource's
// stored values cost nothing however large they are.
func (r *deadPropertyRepo) ListNamesByResources(ctx context.Context, paths []string, after *DeadProperty, maxBytes int) (DeadPropertyPage, error) {
	defer observeDB(ctx, "dead_properties.list_names_by_resources")()
	return r.listPage(ctx, paths, nil, after, maxBytes, true)
}

func (r *deadPropertyRepo) listPage(ctx context.Context, paths []string, names []QName, after *DeadProperty, maxBytes int, namesOnly bool) (DeadPropertyPage, error) {
	page := DeadPropertyPage{NextSize: -1}
	if len(paths) == 0 || (names != nil && len(names) == 0) {
		return page, nil
	}
	namespaces := make([]string, len(names))
	locals := make([]string, len(names))
	for i, name := range names {
		namespaces[i], locals[i] = name.NamespaceURI, name.LocalName
	}
	afterOrd, afterNamespace, afterLocal := int64(0), "", ""
	if after != nil {
		position := slices.Index(paths, after.ResourcePath)
		if position < 0 {
			return page, fmt.Errorf("dead property cursor path %q is not among the paths read", after.ResourcePath)
		}
		afterOrd, afterNamespace, afterLocal = int64(position)+1, after.NamespaceURI, after.LocalName
	}
	rows, err := r.pool.QueryContext(ctx, deadPropertyPageQuery, pq.Array(paths), pq.Array(namespaces), pq.Array(locals), names == nil,
		int64(max(maxBytes, 0)), afterOrd, afterNamespace, afterLocal, int64(DeadPropertyPageRows), namesOnly, int64(DeadPropertyRowOverhead))
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var property DeadProperty
		var size int64
		var fits bool
		if err := rows.Scan(&property.ResourcePath, &property.NamespaceURI, &property.LocalName, &property.CreatedAt, &property.UpdatedAt, &size, &fits, &property.InnerXML); err != nil {
			return DeadPropertyPage{}, err
		}
		if !fits {
			page.Truncated, page.NextSize = true, int(min(size, math.MaxInt))
			continue
		}
		page.Properties = append(page.Properties, property)
	}
	if err := rows.Err(); err != nil {
		return DeadPropertyPage{}, err
	}
	return page, nil
}

func (r *deadPropertyRepo) Apply(ctx context.Context, resourcePath string, mutations []DeadPropertyMutation) error {
	if len(mutations) == 0 {
		return nil
	}
	tx, err := r.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := acquireDAVPathLocks(ctx, tx, resourcePath); err != nil {
		return err
	}
	if err := applyDeadPropertyMutationsTx(ctx, tx, resourcePath, mutations); err != nil {
		return err
	}
	return tx.Commit()
}

// DeadPropertyUsage is what a resource's dead properties count against the
// per-resource quotas: how many there are, and their DeadPropertyStoredSize
// summed.
type DeadPropertyUsage struct {
	Count int64
	Bytes int64
}

// CheckDeadPropertyNames refuses with ErrDeadPropertyQuota a mutation that
// sets a property named past MaxDeadPropertyNameBytes. A removal is never
// refused: it frees what a property stored before the bound held.
func CheckDeadPropertyNames(mutations []DeadPropertyMutation) error {
	for _, mutation := range mutations {
		if !mutation.Remove && len(mutation.NamespaceURI)+len(mutation.LocalName) > MaxDeadPropertyNameBytes {
			return fmt.Errorf("%w: property name is %d octets, past %d", ErrDeadPropertyQuota, len(mutation.NamespaceURI)+len(mutation.LocalName), MaxDeadPropertyNameBytes)
		}
	}
	return nil
}

// CheckDeadPropertyUsage refuses with ErrDeadPropertyQuota a write that left
// a resource's dead properties at after, from before, when after is past a
// per-resource quota the write grew towards. A write that shrinks, or keeps,
// what a resource stored past a quota before it existed is let through, so
// such a resource can always be brought back within it.
func CheckDeadPropertyUsage(before, after DeadPropertyUsage) error {
	if after.Count > MaxDeadPropertiesPerResource && after.Count > before.Count {
		return fmt.Errorf("%w: %d properties, past %d", ErrDeadPropertyQuota, after.Count, MaxDeadPropertiesPerResource)
	}
	if after.Bytes > MaxDeadPropertyBytesPerResource && after.Bytes > before.Bytes {
		return fmt.Errorf("%w: %d octets stored, past %d", ErrDeadPropertyQuota, after.Bytes, MaxDeadPropertyBytesPerResource)
	}
	return nil
}

func deadPropertyUsageTx(ctx context.Context, tx queryExecContext, resourcePath string) (DeadPropertyUsage, error) {
	var usage DeadPropertyUsage
	err := tx.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(SUM(octet_length(namespace_uri)::bigint + octet_length(local_name)::bigint + octet_length(inner_xml)::bigint), 0)
FROM dav_dead_properties
WHERE resource_path = $1`, resourcePath).Scan(&usage.Count, &usage.Bytes)
	return usage, err
}

// applyDeadPropertyMutationsTx applies mutations to the dead properties of
// resourcePath in order, within the caller's transaction, which holds the
// resource's path lock. A write that sets a property is held to the
// per-resource quotas (CheckDeadPropertyNames, CheckDeadPropertyUsage) and
// refused with ErrDeadPropertyQuota, for the caller to roll back whole.
func applyDeadPropertyMutationsTx(ctx context.Context, tx queryExecContext, resourcePath string, mutations []DeadPropertyMutation) error {
	resourcePath = strings.TrimSpace(resourcePath)
	if resourcePath == "" {
		return ErrNotFound
	}
	if err := CheckDeadPropertyNames(mutations); err != nil {
		return err
	}
	sets := slices.ContainsFunc(mutations, func(mutation DeadPropertyMutation) bool { return !mutation.Remove })
	var before DeadPropertyUsage
	if sets {
		var err error
		if before, err = deadPropertyUsageTx(ctx, tx, resourcePath); err != nil {
			return err
		}
	}
	for _, mutation := range mutations {
		if mutation.LocalName == "" {
			return ErrConflict
		}
		if mutation.Remove {
			if _, err := tx.ExecContext(ctx, `DELETE FROM dav_dead_properties WHERE resource_path=$1 AND namespace_uri=$2 AND local_name=$3`, resourcePath, mutation.NamespaceURI, mutation.LocalName); err != nil {
				return err
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
VALUES ($1, $2, $3, $4)
ON CONFLICT (resource_path, namespace_uri, local_name) DO UPDATE SET
    inner_xml=EXCLUDED.inner_xml,
    updated_at=NOW()`, resourcePath, mutation.NamespaceURI, mutation.LocalName, mutation.InnerXML); err != nil {
			return err
		}
	}
	if !sets {
		return nil
	}
	after, err := deadPropertyUsageTx(ctx, tx, resourcePath)
	if err != nil {
		return err
	}
	return CheckDeadPropertyUsage(before, after)
}
