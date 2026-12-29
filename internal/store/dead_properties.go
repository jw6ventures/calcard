package store

import (
	"context"
	"database/sql"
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
	// properties store together: every property's name, value and language
	// octets (DeadPropertyStoredSize).
	MaxDeadPropertyBytesPerResource = 10 << 20
)

// ErrDeadPropertyQuota reports a write that would take a resource's dead
// properties past MaxDeadPropertiesPerResource or
// MaxDeadPropertyBytesPerResource, or set a property whose name is longer
// than MaxDeadPropertyNameBytes. The write is refused whole.
var ErrDeadPropertyQuota = errors.New("dead property quota exceeded")

// DeadPropertyStoredSize is what a property counts against
// MaxDeadPropertyBytesPerResource: its name, value and language octets.
func DeadPropertyStoredSize(namespaceURI, localName, innerXML, lang string) int {
	return len(namespaceURI) + len(localName) + len(innerXML) + len(lang)
}

// DeadPropertyReadSize is what a paged read charges a property it returns:
// the octets of its resource path, name, value and language as returned (the
// last two empty from a names-only read), and DeadPropertyRowOverhead.
func DeadPropertyReadSize(property DeadProperty) int {
	return len(property.ResourcePath) + len(property.NamespaceURI) + len(property.LocalName) + len(property.InnerXML) + len(property.Lang) + DeadPropertyRowOverhead
}

type deadPropertyRepo struct {
	pool dbPool
}

func (r *deadPropertyRepo) ListByResources(ctx context.Context, resourcePaths []string) ([]DeadProperty, error) {
	if len(resourcePaths) == 0 {
		return []DeadProperty{}, nil
	}
	const q = `
SELECT resource_path, namespace_uri, local_name, inner_xml, COALESCE(lang, ''), created_at, updated_at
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
			&property.Lang,
			&property.CreatedAt,
			&property.UpdatedAt,
		); err != nil {
			return nil, err
		}
		result = append(result, property)
	}
	return result, rows.Err()
}

// deadPropertyPageQuery reads a page of every dead property of the paths in
// $1, and deadPropertyNamedPageQuery of those whose (namespace, local name)
// pair is one of $9 and $10 zipped.
var (
	deadPropertyPageQuery      = buildDeadPropertyPageQuery("")
	deadPropertyNamedPageQuery = buildDeadPropertyPageQuery(`
			  AND (d.namespace_uri, d.local_name) IN (SELECT n.ns, n.local FROM unnest($9::text[], $10::text[]) AS n(ns, local))`)
)

// buildDeadPropertyPageQuery builds the read of a page of the dead properties
// of the paths in $1 that selection, a further condition on d, keeps: in order
// of their path's first position in $1, then namespace and local name,
// starting after the property at position $3 (0: from the first) named $4 and
// $5. Each row is sized as DeadPropertyReadSize sizes it -- path, name and,
// unless $7 reads names alone, value and language octets, plus $8 -- and a row
// is returned whole while it is among the first $6 and the running total of
// sizes stays within $2 (no byte cap when $2 <= 0). One more row is then
// returned without its value or language but with its size, marking the read as
// truncated, and the rest are not read.
//
// The path the cursor is on and the paths after it are read by separate
// branches, so that the cursor bounds the primary key range by itself: ORed
// with the path's position in a single branch, it would only filter, and each
// page would read again every property the pages before it returned.
//
// Each of these paths gives at most $6 + 1 rows, and a read of every property
// reads no more than those, once the table has statistics: PostgreSQL reads
// them in key order from an index and stops. Three things keep it from reading
// a large resource whole and sorting it instead:
//   - The limit on a path is a subquery. Were its value visible to the
//     planner, a limit above the rows it expects of a path, few in most
//     tables, would tell it that every path is read to its end anyway.
//   - Both indexes that lead with the path go on to the name, so neither gives
//     a path's rows out of order.
//   - selection is left out of a read of every property, rather than made to
//     pass, so it does not lower the rows expected of a path.
//
// A read of named properties can still read a whole path to find them.
//
// PostgreSQL scans a table of a few pages rather than look a path up in an
// index, and would do so once for every path. A small table is read in one pass
// for all of them instead (one_pass), when it cannot hold more rows than the
// pages of these paths and one more. A row takes at least 48 bytes, however
// short its text: a 24-byte header, 8 for the text columns once padded to align
// the timestamps, and 16 for those. The cap of 256 KiB keeps each page over a
// large collection from reading the table. The rows are materialized
// before they are joined to the paths, since a join to the table itself may
// scan it once for every path too.
//
// Each row carries its value from where it was found, so no row is looked up
// again. A value too large to store in the row is carried as a reference to it
// and sized from its header; only a value the page returns is fetched.
//
// Every comparison with $2, $3 and $6 casts them to bigint: PostgreSQL types
// a parameter from its first use, and a bare `$2 <= 0` would make it int4,
// so the math.MaxInt an unlimited multistatus ceiling is carried as would
// fail to bind.
func buildDeadPropertyPageQuery(selection string) string {
	const candidateColumns = `d.resource_path, d.namespace_uri, d.local_name, d.created_at, d.updated_at,
			       CASE WHEN $7::boolean THEN '' ELSE d.inner_xml END AS value,
			       CASE WHEN $7::boolean THEN '' ELSE COALESCE(d.lang, '') END AS lang,
			       octet_length(d.resource_path)::bigint + octet_length(d.namespace_uri)::bigint + octet_length(d.local_name)::bigint
			       + CASE WHEN $7::boolean THEN 0 ELSE octet_length(d.inner_xml)::bigint + COALESCE(octet_length(d.lang), 0) END + $8::bigint AS size`
	pathCandidates := `
			SELECT ` + candidateColumns + `
			FROM dav_dead_properties d
			WHERE d.resource_path = p.path` + selection
	const pathPage = `
			ORDER BY d.namespace_uri, d.local_name
			LIMIT (SELECT $6::bigint + 1)`
	return `
WITH paths AS (
	SELECT p.path, MIN(p.ord) AS ord
	FROM unnest($1::text[]) WITH ORDINALITY AS p(path, ord)
	GROUP BY p.path
	HAVING MIN(p.ord) >= $3::bigint
), small_table AS (
	SELECT pg_relation_size('dav_dead_properties') <= LEAST(256 * 1024, 48 * ($6::bigint + 1) * (SELECT COUNT(*) + 1 FROM paths)) AS one_pass
), small_table_rows AS MATERIALIZED (
	SELECT ` + candidateColumns + `
	FROM dav_dead_properties d
	WHERE (SELECT one_pass FROM small_table)` + selection + `
), candidates AS (
	(
		SELECT p.ord, d.*
		FROM paths p
		JOIN small_table_rows d ON d.resource_path = p.path
		WHERE p.ord > $3::bigint OR (d.namespace_uri, d.local_name) > ($4::text, $5::text)
	)
	UNION ALL
	(
		SELECT p.ord, d.*
		FROM paths p
		CROSS JOIN LATERAL (
			(` + pathCandidates + `
			  AND p.ord = $3::bigint AND (d.namespace_uri, d.local_name) > ($4::text, $5::text)` + pathPage + `)
			UNION ALL
			(` + pathCandidates + `
			  AND p.ord > $3::bigint` + pathPage + `)
		) d
		WHERE NOT (SELECT one_pass FROM small_table)
	)
	ORDER BY ord, namespace_uri, local_name
	LIMIT $6::bigint + 1
), sized AS (
	SELECT c.*, SUM(c.size) OVER w AS through, ROW_NUMBER() OVER w AS n
	FROM candidates c
	WINDOW w AS (ORDER BY c.ord, c.namespace_uri, c.local_name ROWS UNBOUNDED PRECEDING)
)
SELECT s.resource_path, s.namespace_uri, s.local_name, s.created_at, s.updated_at, s.size,
       (s.n <= $6::bigint AND ($2::bigint <= 0 OR s.through <= $2::bigint)) AS fits,
       CASE WHEN s.n <= $6::bigint AND ($2::bigint <= 0 OR s.through <= $2::bigint) THEN s.value ELSE '' END,
       CASE WHEN s.n <= $6::bigint AND ($2::bigint <= 0 OR s.through <= $2::bigint) THEN s.lang ELSE '' END
FROM sized s
WHERE $2::bigint <= 0 OR s.through - s.size <= $2::bigint
ORDER BY s.ord, s.namespace_uri, s.local_name`
}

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
// paths, reading names alone: inner_xml and lang are never returned, so a
// resource's stored values cost nothing however large they are.
func (r *deadPropertyRepo) ListNamesByResources(ctx context.Context, paths []string, after *DeadProperty, maxBytes int) (DeadPropertyPage, error) {
	defer observeDB(ctx, "dead_properties.list_names_by_resources")()
	return r.listPage(ctx, paths, nil, after, maxBytes, true)
}

func (r *deadPropertyRepo) listPage(ctx context.Context, paths []string, names []QName, after *DeadProperty, maxBytes int, namesOnly bool) (DeadPropertyPage, error) {
	page := DeadPropertyPage{NextSize: -1}
	if len(paths) == 0 || (names != nil && len(names) == 0) {
		return page, nil
	}
	afterOrd, afterNamespace, afterLocal := int64(0), "", ""
	if after != nil {
		position := slices.Index(paths, after.ResourcePath)
		if position < 0 {
			return page, fmt.Errorf("dead property cursor path %q is not among the paths read", after.ResourcePath)
		}
		afterOrd, afterNamespace, afterLocal = int64(position)+1, after.NamespaceURI, after.LocalName
	}
	query := deadPropertyPageQuery
	args := []any{pq.Array(paths), int64(max(maxBytes, 0)), afterOrd, afterNamespace, afterLocal,
		int64(DeadPropertyPageRows), namesOnly, int64(DeadPropertyRowOverhead)}
	if names != nil {
		namespaces := make([]string, len(names))
		locals := make([]string, len(names))
		for i, name := range names {
			namespaces[i], locals[i] = name.NamespaceURI, name.LocalName
		}
		query = deadPropertyNamedPageQuery
		args = append(args, pq.Array(namespaces), pq.Array(locals))
	}
	rows, err := r.pool.QueryContext(ctx, query, args...)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	return scanDeadPropertyPage(rows.Rows)
}

func scanDeadPropertyPage(rows *sql.Rows) (DeadPropertyPage, error) {
	page := DeadPropertyPage{NextSize: -1}
	for rows.Next() {
		var property DeadProperty
		var size int64
		var fits bool
		if err := rows.Scan(&property.ResourcePath, &property.NamespaceURI, &property.LocalName, &property.CreatedAt, &property.UpdatedAt, &size, &fits, &property.InnerXML, &property.Lang); err != nil {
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
	tx, err := r.pool.BeginTx(ctx, DeadPropertyQuotaTxOptions())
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

// DeadPropertyQuotaError is the ErrDeadPropertyQuota a write that sets dead
// properties is refused with. Names are the properties it set that are
// responsible, in request order: each one named past
// MaxDeadPropertyNameBytes or, when the write would take the resource past
// MaxDeadPropertiesPerResource, each one it adds, or past
// MaxDeadPropertyBytesPerResource, each one it grows. RFC 4918 §9.2.1 gives
// those 507 (Insufficient Storage) and every other instruction of the atomic
// update 424 (Failed Dependency).
type DeadPropertyQuotaError struct {
	Names  []QName
	reason string
}

func (e *DeadPropertyQuotaError) Error() string {
	return ErrDeadPropertyQuota.Error() + ": " + e.reason
}

func (e *DeadPropertyQuotaError) Unwrap() error { return ErrDeadPropertyQuota }

// CheckDeadPropertyMutations refuses with a *DeadPropertyQuotaError
// mutations that, applied in order to a resource whose dead properties are at
// usage, would set a property named past MaxDeadPropertyNameBytes or take the
// resource past a per-resource quota the write grows towards. existing holds
// the DeadPropertyStoredSize of each property the mutations name that the
// resource stores; a name absent from it is not stored. A removal is never
// refused, and a write that shrinks, or keeps, what a resource stored past a
// quota before it existed is let through, so such a resource can always be
// brought back within it.
func CheckDeadPropertyMutations(usage DeadPropertyUsage, existing map[QName]int64, mutations []DeadPropertyMutation) error {
	final := make(map[QName]int64, len(existing))
	for name, size := range existing {
		final[name] = size
	}
	// Membership in longNames and blamed is kept in sets, the slices
	// keeping request order, so the checks stay linear in the mutations a
	// request submits, which the quotas do not bound.
	var longNames []QName
	isLong := make(map[QName]struct{})
	for _, mutation := range mutations {
		name := QName{NamespaceURI: mutation.NamespaceURI, LocalName: mutation.LocalName}
		if mutation.Remove {
			delete(final, name)
			continue
		}
		if len(name.NamespaceURI)+len(name.LocalName) > MaxDeadPropertyNameBytes {
			if _, seen := isLong[name]; !seen {
				isLong[name] = struct{}{}
				longNames = append(longNames, name)
			}
		}
		final[name] = int64(DeadPropertyStoredSize(mutation.NamespaceURI, mutation.LocalName, mutation.InnerXML, mutation.Lang))
	}
	if len(longNames) != 0 {
		return &DeadPropertyQuotaError{Names: longNames, reason: fmt.Sprintf("%d property names past %d octets", len(longNames), MaxDeadPropertyNameBytes)}
	}
	after := usage
	for _, size := range existing {
		after.Count--
		after.Bytes -= size
	}
	for _, size := range final {
		after.Count++
		after.Bytes += size
	}
	countOver := after.Count > MaxDeadPropertiesPerResource && after.Count > usage.Count
	bytesOver := after.Bytes > MaxDeadPropertyBytesPerResource && after.Bytes > usage.Bytes
	if !countOver && !bytesOver {
		return nil
	}
	var blamed []QName
	isBlamed := make(map[QName]struct{})
	for _, mutation := range mutations {
		name := QName{NamespaceURI: mutation.NamespaceURI, LocalName: mutation.LocalName}
		size, kept := final[name]
		if !kept {
			continue
		}
		if _, seen := isBlamed[name]; seen {
			continue
		}
		before, had := existing[name]
		if countOver && !had || bytesOver && size > before {
			isBlamed[name] = struct{}{}
			blamed = append(blamed, name)
		}
	}
	if countOver {
		return &DeadPropertyQuotaError{Names: blamed, reason: fmt.Sprintf("%d properties, past %d", after.Count, MaxDeadPropertiesPerResource)}
	}
	return &DeadPropertyQuotaError{Names: blamed, reason: fmt.Sprintf("%d octets stored, past %d", after.Bytes, MaxDeadPropertyBytesPerResource)}
}

// DeadPropertyQuotaTxOptions are the options of every transaction that holds
// a resource's dead properties to the per-resource quotas. The check reads the
// resource's rows once its path lock (acquireDAVPathLocks) is held, and only
// under READ COMMITTED does each statement see what a writer that held the
// lock before it committed. Under a session default of REPEATABLE READ or
// SERIALIZABLE the snapshot is taken by the transaction's first statement,
// ahead of the lock, so two writes adding a property each to a resource one
// short of a quota would both count from the same total and both pass.
func DeadPropertyQuotaTxOptions() *sql.TxOptions {
	return &sql.TxOptions{Isolation: sql.LevelReadCommitted}
}

func deadPropertyUsageTx(ctx context.Context, tx queryExecContext, resourcePath string) (DeadPropertyUsage, error) {
	var usage DeadPropertyUsage
	err := tx.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(SUM(octet_length(namespace_uri)::bigint + octet_length(local_name)::bigint + octet_length(inner_xml)::bigint + COALESCE(octet_length(lang), 0)), 0)
FROM dav_dead_properties
WHERE resource_path = $1`, resourcePath).Scan(&usage.Count, &usage.Bytes)
	return usage, err
}

// existingDeadPropertySizesTx reads the DeadPropertyStoredSize of each
// property mutations name that resourcePath stores. Each property is asked
// for once, and each namespace sent once, the properties naming theirs by
// ordinal: a request may repeat a property, or name many under one long
// namespace, far more often than the quotas let it store, and the query's
// arguments stay within the size of the request that named them. The
// namespaces are joined by ordinal rather than subscripted, since a
// subscript into an array of text walks the elements before it.
func existingDeadPropertySizesTx(ctx context.Context, tx queryExecContext, resourcePath string, mutations []DeadPropertyMutation) (map[QName]int64, error) {
	var namespaces, locals []string
	var namespaceIndexes []int64
	namespaceIndex := make(map[string]int64)
	asked := make(map[QName]struct{}, len(mutations))
	for _, mutation := range mutations {
		name := QName{NamespaceURI: mutation.NamespaceURI, LocalName: mutation.LocalName}
		if _, seen := asked[name]; seen {
			continue
		}
		asked[name] = struct{}{}
		index, known := namespaceIndex[name.NamespaceURI]
		if !known {
			namespaces = append(namespaces, name.NamespaceURI)
			index = int64(len(namespaces)) // WITH ORDINALITY counts from 1
			namespaceIndex[name.NamespaceURI] = index
		}
		namespaceIndexes = append(namespaceIndexes, index)
		locals = append(locals, name.LocalName)
	}
	rows, err := tx.QueryContext(ctx, `
SELECT d.namespace_uri, d.local_name, octet_length(d.namespace_uri)::bigint + octet_length(d.local_name)::bigint + octet_length(d.inner_xml)::bigint + COALESCE(octet_length(d.lang), 0)
FROM unnest($2::bigint[], $3::text[]) AS m(namespace_index, local_name)
JOIN unnest($4::text[]) WITH ORDINALITY AS n(namespace_uri, namespace_index)
  ON n.namespace_index = m.namespace_index
JOIN dav_dead_properties d
  ON d.resource_path = $1
 AND d.namespace_uri = n.namespace_uri
 AND d.local_name = m.local_name`,
		resourcePath, pq.Array(namespaceIndexes), pq.Array(locals), pq.Array(namespaces))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	existing := make(map[QName]int64)
	for rows.Next() {
		var name QName
		var size int64
		if err := rows.Scan(&name.NamespaceURI, &name.LocalName, &size); err != nil {
			return nil, err
		}
		existing[name] = size
	}
	return existing, rows.Err()
}

// lastDeadPropertyMutations returns the last mutation of each property
// mutations name, in the order those come. Each mutation replaces or removes
// the whole property, so applying them alone leaves what applying every one of
// mutations in order would.
func lastDeadPropertyMutations(mutations []DeadPropertyMutation) []DeadPropertyMutation {
	last := make(map[QName]int, len(mutations))
	for i, mutation := range mutations {
		last[QName{NamespaceURI: mutation.NamespaceURI, LocalName: mutation.LocalName}] = i
	}
	kept := make([]DeadPropertyMutation, 0, len(last))
	for i, mutation := range mutations {
		if last[QName{NamespaceURI: mutation.NamespaceURI, LocalName: mutation.LocalName}] == i {
			kept = append(kept, mutation)
		}
	}
	return kept
}

// applyDeadPropertyMutationsTx applies mutations to the dead properties of
// resourcePath as if in order, within the caller's transaction, which holds the
// resource's path lock and was begun with DeadPropertyQuotaTxOptions. A write
// that sets a property is held to the per-resource quotas
// (CheckDeadPropertyMutations) before anything is written, and refused with a
// *DeadPropertyQuotaError for the caller to roll back whole. Every mutation is
// checked, but only the last of each property is written, so repeating a
// property costs no further statements.
func applyDeadPropertyMutationsTx(ctx context.Context, tx queryExecContext, resourcePath string, mutations []DeadPropertyMutation) error {
	resourcePath = strings.TrimSpace(resourcePath)
	if resourcePath == "" {
		return ErrNotFound
	}
	for _, mutation := range mutations {
		if mutation.LocalName == "" {
			return ErrConflict
		}
	}
	if slices.ContainsFunc(mutations, func(mutation DeadPropertyMutation) bool { return !mutation.Remove }) {
		usage, err := deadPropertyUsageTx(ctx, tx, resourcePath)
		if err != nil {
			return err
		}
		existing, err := existingDeadPropertySizesTx(ctx, tx, resourcePath, mutations)
		if err != nil {
			return err
		}
		if err := CheckDeadPropertyMutations(usage, existing, mutations); err != nil {
			return err
		}
	}
	for _, mutation := range lastDeadPropertyMutations(mutations) {
		if mutation.Remove {
			if _, err := tx.ExecContext(ctx, `DELETE FROM dav_dead_properties WHERE resource_path=$1 AND namespace_uri=$2 AND local_name=$3`, resourcePath, mutation.NamespaceURI, mutation.LocalName); err != nil {
				return err
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang)
VALUES ($1, $2, $3, $4, NULLIF($5, ''))
ON CONFLICT (resource_path, namespace_uri, local_name) DO UPDATE SET
    inner_xml=EXCLUDED.inner_xml,
    lang=EXCLUDED.lang,
    updated_at=NOW()`, resourcePath, mutation.NamespaceURI, mutation.LocalName, mutation.InnerXML, mutation.Lang); err != nil {
			return err
		}
	}
	return nil
}

// DeadPropertyCopyQuotaError is the ErrDeadPropertyQuota a COPY is refused
// with when a resource it would duplicate carries dead properties its copy
// could not store: more than MaxDeadPropertiesPerResource, more than
// MaxDeadPropertyBytesPerResource together, or one named past
// MaxDeadPropertyNameBytes. A source stored past a quota before the quota
// existed is refused too: the copy is a new resource, and RFC 4918 §11.5 has
// the server answer 507 (Insufficient Storage) for what it cannot record.
// SourcePaths are the state paths of the refused sources, in the order the
// COPY named them.
type DeadPropertyCopyQuotaError struct {
	SourcePaths []string
}

func (e *DeadPropertyCopyQuotaError) Error() string {
	return fmt.Sprintf("%s: copying %d resources", ErrDeadPropertyQuota, len(e.SourcePaths))
}

func (e *DeadPropertyCopyQuotaError) Unwrap() error { return ErrDeadPropertyQuota }

// checkCopySourceDeadPropertiesTx refuses with a *DeadPropertyCopyQuotaError
// a COPY of the resources at fromPaths when any carries dead properties past
// a per-resource quota, which its copy would carry too. It runs before any
// row is copied, in the transaction that copies them and holds the sources'
// collection path locks, so the rows it reads are the ones the copy takes;
// checking them first means a legacy row the destination could not even
// index -- a name past the bound joined with a longer destination path --
// is refused 507 rather than failing the insert.
func checkCopySourceDeadPropertiesTx(ctx context.Context, tx queryExecContext, fromPaths []string) error {
	if len(fromPaths) == 0 {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `
SELECT m.from_path
FROM unnest($1::text[]) WITH ORDINALITY AS m(from_path, position)
CROSS JOIN LATERAL (
    SELECT COUNT(*) AS properties,
           COALESCE(SUM(octet_length(d.namespace_uri)::bigint + octet_length(d.local_name)::bigint + octet_length(d.inner_xml)::bigint + COALESCE(octet_length(d.lang), 0)), 0) AS octets,
           COALESCE(MAX(octet_length(d.namespace_uri) + octet_length(d.local_name)), 0) AS longest_name
    FROM dav_dead_properties d
    WHERE d.resource_path = m.from_path
) u
WHERE u.properties > $2 OR u.octets > $3 OR u.longest_name > $4
ORDER BY m.position`,
		pq.Array(fromPaths), MaxDeadPropertiesPerResource, MaxDeadPropertyBytesPerResource, MaxDeadPropertyNameBytes)
	if err != nil {
		return err
	}
	defer rows.Close()
	var refused []string
	for rows.Next() {
		var fromPath string
		if err := rows.Scan(&fromPath); err != nil {
			return err
		}
		refused = append(refused, fromPath)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(refused) != 0 {
		return &DeadPropertyCopyQuotaError{SourcePaths: refused}
	}
	return nil
}
