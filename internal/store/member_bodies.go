package store

import (
	"context"
	"database/sql"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// MemberBodyRef names one member of a collection as a REPORT authorized it:
// the row its metadata read found under ResourceName, and the ACL entries its
// read decision was taken on.
type MemberBodyRef struct {
	ResourceName string
	ID           int64
	ETag         string
	// ACL is MemberACLFingerprint of the entries the decision read at the
	// collection's ACL path and at the member's.
	ACL string
}

// BoundMember is one member a body read found under a ref's name.
type BoundMember[T any] struct {
	// Ref is the index of the ref naming the member.
	Ref int
	// Row is the member holding the name in the read's snapshot. Only a
	// bound row carries its body; any row carries its current BodySize.
	Row T
	// Bound reports that Row is the version the ref names -- its id and
	// entity tag -- under the very ACL entries the ref's decision read. The
	// decision taken on the ref is then the one the read's own snapshot
	// gives, so the body is returned under it; a row that is not bound is
	// returned without its body, for the caller to decide afresh.
	Bound bool
}

// MemberBodies is one bounded read of member bodies.
type MemberBodies[T any] struct {
	// Members holds, in ref order, what the read found under each of the
	// first Read refs whose name the collection holds.
	Members []BoundMember[T]
	// Read is how many leading refs the read settled: each is in Members or
	// names nothing the collection holds. It is at least one for a read of
	// any ref; the refs past it were left for a later read because their
	// bodies would take the read past its byte cap.
	Read int
}

// MemberACLFingerprint names the set of ACL entries stored at a collection's
// ACL path and at one member's, by entry id: an entry is never rewritten in
// place -- replacing an ACL deletes its entries and inserts new ones, and a
// MOVE carries entries to another path under the ids they had -- so two reads
// giving one fingerprint read the same entries at the same paths. The
// PostgreSQL body reads compute the same spelling in SQL.
func MemberACLFingerprint(collectionPath string, entries ...[]ACLEntry) string {
	type marked struct {
		id         int64
		collection bool
	}
	var all []marked
	for _, list := range entries {
		for _, entry := range list {
			all = append(all, marked{id: entry.ID, collection: entry.ResourcePath == collectionPath})
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].id < all[j].id })
	var b strings.Builder
	for i, entry := range all {
		if i > 0 {
			b.WriteByte(',')
		}
		if entry.collection {
			b.WriteByte('c')
		} else {
			b.WriteByte('m')
		}
		b.WriteString(strconv.FormatInt(entry.id, 10))
	}
	return b.String()
}

// memberBodiesQuery reads the bodies of the members refs name, from one
// statement and so from one snapshot. It takes the collection id ($1), the
// refs' names, ids, entity tags, ACL fingerprints and member ACL paths ($2 to
// $6), the collection's ACL path ($7) and the byte cap ($8).
//
// Each name is matched to the row holding it, and the row is bound when it
// is still the version the ref names under the ACL entries the ref's
// decision read; only a bound row's body is read. The cap is applied to the
// bodies' current sizes, read from the stored values' headers before any
// body is fetched: bound bodies are taken in ref order while their running
// total stays within it, and the first is taken whatever its size, so one
// read returns at most the cap's worth of bodies, or a single larger one.
// The bodies are fetched by joining the chosen rows back to the table, so no
// body is carried through the window that sizes them.
const memberBodiesQuery = `
WITH refs AS (
	SELECT r.name, r.ref_id, r.ref_etag, r.acl, r.member_path, r.ord
	FROM unnest($2::text[], $3::bigint[], $4::text[], $5::text[], $6::text[]) WITH ORDINALITY AS r(name, ref_id, ref_etag, acl, member_path, ord)
), held AS (
	SELECT r.ord, m.id, m.{{collection}}, m.uid, m.resource_name, m.etag, m.last_modified,
	       octet_length(m.{{body}}) AS size,
	       (m.id = r.ref_id AND m.etag = r.ref_etag AND r.acl = COALESCE((
	           SELECT string_agg(CASE WHEN a.resource_path = $7 THEN 'c' ELSE 'm' END || a.id::text, ',' ORDER BY a.id)
	           FROM acl_entries a
	           WHERE a.resource_path = $7 OR a.resource_path = r.member_path), '')) AS bound
	FROM refs r
	JOIN {{table}} m ON m.{{collection}} = $1 AND m.resource_name = r.name
), sized AS (
	SELECT held.*,
	       SUM(CASE WHEN bound THEN size ELSE 0 END) OVER w AS through,
	       COUNT(*) FILTER (WHERE bound) OVER w AS nth
	FROM held
	WINDOW w AS (ORDER BY ord ROWS UNBOUNDED PRECEDING)
)
SELECT s.ord, s.id, s.{{collection}}, s.uid, s.resource_name, s.etag, s.last_modified, s.size, s.bound,
       CASE WHEN s.bound AND (s.through <= $8 OR s.nth = 1) THEN m.{{body}} END
FROM sized s
JOIN {{table}} m ON m.id = s.id
ORDER BY s.ord`

func memberBodiesQueryFor(table, collection, body string) string {
	return strings.NewReplacer("{{table}}", table, "{{collection}}", collection, "{{body}}", body).Replace(memberBodiesQuery)
}

var (
	eventBodiesQuery   = memberBodiesQueryFor("events", "calendar_id", "raw_ical")
	contactBodiesQuery = memberBodiesQueryFor("contacts", "address_book_id", "raw_vcard")
)

// boundRow is one row memberBodiesQuery returns.
type boundRow struct {
	ord          int
	id           int64
	collectionID int64
	uid          string
	resourceName string
	etag         string
	lastModified time.Time
	size         int
	bound        bool
	body         sql.NullString
}

// readMemberBodies runs memberBodiesQuery and settles its rows into the
// refs the read answered: a bound row whose body the cap held back ends the
// read, and everything from its ref on is left for the next.
func readMemberBodies[T any](ctx context.Context, pool *sql.DB, query string, collectionID int64, collectionACLPath string, refs []MemberBodyRef, maxBytes int, row func(boundRow) T) (MemberBodies[T], error) {
	if len(refs) == 0 {
		return MemberBodies[T]{}, nil
	}
	names := make([]string, len(refs))
	ids := make([]int64, len(refs))
	etags := make([]string, len(refs))
	acls := make([]string, len(refs))
	paths := make([]string, len(refs))
	for i, ref := range refs {
		names[i], ids[i], etags[i], acls[i] = ref.ResourceName, ref.ID, ref.ETag, ref.ACL
		paths[i] = MemberStatePath(collectionACLPath, ref.ResourceName)
	}
	rows, err := pool.QueryContext(ctx, query, collectionID, pq.Array(names), pq.Array(ids), pq.Array(etags), pq.Array(acls), pq.Array(paths), collectionACLPath, maxBytes)
	if err != nil {
		return MemberBodies[T]{}, err
	}
	defer rows.Close()
	result := MemberBodies[T]{Read: len(refs)}
	for rows.Next() {
		var r boundRow
		if err := rows.Scan(&r.ord, &r.id, &r.collectionID, &r.uid, &r.resourceName, &r.etag, &r.lastModified, &r.size, &r.bound, &r.body); err != nil {
			return MemberBodies[T]{}, err
		}
		ref := r.ord - 1
		if ref >= result.Read {
			continue
		}
		if r.bound && !r.body.Valid {
			result.Read = ref
			continue
		}
		result.Members = append(result.Members, BoundMember[T]{Ref: ref, Row: row(r), Bound: r.bound})
	}
	if err := rows.Err(); err != nil {
		return MemberBodies[T]{}, err
	}
	return result, nil
}

// ReadBoundBodies reads the bodies of the events refs name, as
// memberBodiesQuery describes, at most maxBytes of them or a single larger
// one.
func (r *eventRepo) ReadBoundBodies(ctx context.Context, calendarID int64, collectionACLPath string, refs []MemberBodyRef, maxBytes int) (MemberBodies[Event], error) {
	defer observeDB(ctx, "events.read_bound_bodies")()
	return readMemberBodies(ctx, r.pool, eventBodiesQuery, calendarID, collectionACLPath, refs, maxBytes, func(row boundRow) Event {
		return Event{
			ID: row.id, CalendarID: row.collectionID, UID: row.uid, ResourceName: row.resourceName,
			ETag: row.etag, LastModified: row.lastModified, BodySize: row.size, RawICAL: row.body.String,
		}
	})
}

// ReadBoundBodies is eventRepo.ReadBoundBodies for contacts.
func (r *contactRepo) ReadBoundBodies(ctx context.Context, addressBookID int64, collectionACLPath string, refs []MemberBodyRef, maxBytes int) (MemberBodies[Contact], error) {
	defer observeDB(ctx, "contacts.read_bound_bodies")()
	return readMemberBodies(ctx, r.pool, contactBodiesQuery, addressBookID, collectionACLPath, refs, maxBytes, func(row boundRow) Contact {
		return Contact{
			ID: row.id, AddressBookID: row.collectionID, UID: row.uid, ResourceName: row.resourceName,
			ETag: row.etag, LastModified: row.lastModified, BodySize: row.size, RawVCard: row.body.String,
		}
	})
}
