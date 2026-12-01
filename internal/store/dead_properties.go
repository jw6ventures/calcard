package store

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/lib/pq"
)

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

// deadPropertiesSelectedQuery reads the dead properties of the paths in $1
// whose (namespace, local name) pair is one of $2 and $3 zipped, or every one
// when $4 is set, in order of their path's first position in $1, then
// namespace and local name, starting after the property at position $6 (0:
// from the first) named $7 and $8. With a positive cap ($5) a value is
// returned while the running total of value octets stays within it; past
// that, one more row is returned without its value but with its size,
// marking the read as truncated, and the rest are not read. Sizes come from
// the stored values' headers, and values are fetched by joining the chosen
// rows back to the table, so no value is carried through the window that
// sizes them.
//
// Every comparison with $5 and $6 casts them to bigint: PostgreSQL types a
// parameter from its first use, and a bare `$5 <= 0` would make it int4, so
// the math.MaxInt an unlimited multistatus ceiling is carried as would fail to
// bind.
const deadPropertiesSelectedQuery = `
WITH paths AS (
	SELECT p.path, MIN(p.ord) AS ord
	FROM unnest($1::text[]) WITH ORDINALITY AS p(path, ord)
	GROUP BY p.path
), sized AS (
	SELECT d.resource_path, d.namespace_uri, d.local_name, p.ord,
	       octet_length(d.inner_xml)::bigint AS size,
	       SUM(octet_length(d.inner_xml)::bigint) OVER (ORDER BY p.ord, d.namespace_uri, d.local_name ROWS UNBOUNDED PRECEDING) AS through
	FROM paths p
	JOIN dav_dead_properties d ON d.resource_path = p.path
	WHERE ($4 OR (d.namespace_uri, d.local_name) IN (SELECT n.ns, n.local FROM unnest($2::text[], $3::text[]) AS n(ns, local)))
	  AND ($6::bigint = 0 OR (p.ord, d.namespace_uri, d.local_name) > ($6::bigint, $7::text, $8::text))
)
SELECT s.resource_path, s.namespace_uri, s.local_name, d.created_at, d.updated_at, s.size,
       ($5::bigint <= 0 OR s.through <= $5::bigint) AS fits,
       CASE WHEN $5::bigint <= 0 OR s.through <= $5::bigint THEN d.inner_xml ELSE '' END
FROM sized s
JOIN dav_dead_properties d
  ON d.resource_path = s.resource_path AND d.namespace_uri = s.namespace_uri AND d.local_name = s.local_name
WHERE $5::bigint <= 0 OR s.through - s.size <= $5::bigint
ORDER BY s.ord, s.namespace_uri, s.local_name`

// ListByResourcesSelected reads the dead properties of the resources at paths
// that names selects (all of them when names is nil), in path order, then
// namespace and local name, starting after the property after when it is set,
// and at most maxBytes of values when maxBytes is positive.
func (r *deadPropertyRepo) ListByResourcesSelected(ctx context.Context, paths []string, names []QName, after *DeadProperty, maxBytes int) (DeadPropertyPage, error) {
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
	defer observeDB(ctx, "dead_properties.list_by_resources_selected")()
	rows, err := r.pool.QueryContext(ctx, deadPropertiesSelectedQuery, pq.Array(paths), pq.Array(namespaces), pq.Array(locals), names == nil,
		int64(max(maxBytes, 0)), afterOrd, afterNamespace, afterLocal)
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

// ListNamesByResources reads the names of the dead properties of the resources
// at paths, keyed by path, without their values: inner_xml is never selected,
// so a resource's stored values cost nothing however large they are.
func (r *deadPropertyRepo) ListNamesByResources(ctx context.Context, paths []string) (map[string][]DeadProperty, error) {
	result := map[string][]DeadProperty{}
	if len(paths) == 0 {
		return result, nil
	}
	const q = `
SELECT resource_path, namespace_uri, local_name, created_at, updated_at
FROM dav_dead_properties
WHERE resource_path = ANY($1)
ORDER BY resource_path, namespace_uri, local_name`
	defer observeDB(ctx, "dead_properties.list_names_by_resources")()
	rows, err := r.pool.QueryContext(ctx, q, pq.Array(paths))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var property DeadProperty
		if err := rows.Scan(&property.ResourcePath, &property.NamespaceURI, &property.LocalName, &property.CreatedAt, &property.UpdatedAt); err != nil {
			return nil, err
		}
		result[property.ResourcePath] = append(result[property.ResourcePath], property)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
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

func applyDeadPropertyMutationsTx(ctx context.Context, tx execContext, resourcePath string, mutations []DeadPropertyMutation) error {
	resourcePath = strings.TrimSpace(resourcePath)
	if resourcePath == "" {
		return ErrNotFound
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
	return nil
}
