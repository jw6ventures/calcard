package store

import (
	"context"
	"database/sql"
	"strings"

	"github.com/lib/pq"
)

// BoundMember is one member a body read found under one of its ids.
type BoundMember[T any] struct {
	// Ref is the index of the id the member holds.
	Ref int
	// Row is the member, its body included.
	Row T
}

// MemberBodies is one capped read of member bodies.
type MemberBodies[T any] struct {
	// Members holds, in id order, the member found under each of the first
	// Read ids the collection holds.
	Members []BoundMember[T]
	// Read is how many leading ids the read settled: each is in Members or
	// identifies no member of the collection. It is at least one for a read of
	// any id; the ids past it were left for a later read because their bodies
	// would take the read past its byte cap.
	Read int
}

// memberBodiesQuery reads the bodies of the members ids identify, from one
// statement. It takes the collection id ($1), the member row ids ($2) and the
// byte cap ($3).
//
// Members are addressed by row id rather than by resource name: the id is
// the row a caller's metadata read found and its access decision was taken
// on, and it addresses that row whatever its name -- a legacy row stored with
// an empty resource_name is addressed by its UID (RFC 4791 section 5.3.2,
// RFC 6352 section 5.1 leave the resource name to the server) and has no
// resource_name a name lookup could match. An id outside the collection
// names nothing.
//
// The cap is applied to the bodies' current sizes, read from the stored
// values' headers before any body is fetched: bodies are taken in id order
// while their running total stays within it, and the first is taken whatever
// its size, so one read returns at most the cap's worth of bodies, or a single
// larger one. A body that grew after the caller sized its batch is therefore
// still held to the cap. The bodies are fetched by joining the chosen rows
// back to the table, so no body is carried through the window that sizes
// them. The statement carries no access decision: a caller that needs its
// decision and the bodies to agree reads both inside one ReadSnapshot.
const memberBodiesQuery = `
WITH held AS (
	SELECT r.ord, m.id, octet_length(m.{{body}}) AS size
	FROM unnest($2::bigint[]) WITH ORDINALITY AS r(id, ord)
	JOIN {{table}} m ON m.{{collection}} = $1 AND m.id = r.id
), sized AS (
	SELECT held.*,
	       SUM(size) OVER w AS through,
	       ROW_NUMBER() OVER w AS nth
	FROM held
	WINDOW w AS (ORDER BY ord ROWS UNBOUNDED PRECEDING)
)
SELECT s.ord, CASE WHEN s.through <= $3 OR s.nth = 1 THEN m.{{body}} END,
       m.id, m.{{collection}}, m.uid, m.resource_name, s.size, m.etag, m.last_modified{{extra}}
FROM sized s
JOIN {{table}} m ON m.id = s.id
ORDER BY s.ord`

func memberBodiesQueryFor(table, collection, body, extra string) string {
	return strings.NewReplacer("{{table}}", table, "{{collection}}", collection, "{{body}}", body, "{{extra}}", extra).Replace(memberBodiesQuery)
}

var (
	// An event's body read carries the denormalized time range a free-busy
	// report falls back on for a row whose body leaves it implicit.
	eventBodiesQuery   = memberBodiesQueryFor("events", "calendar_id", "raw_ical", ", m.dtstart, m.dtend, m.all_day")
	contactBodiesQuery = memberBodiesQueryFor("contacts", "address_book_id", "raw_vcard", "")
)

// readMemberBodies runs memberBodiesQuery and settles its rows into the ids
// the read answered: a row whose body the cap held back ends the read, and
// everything from its id on is left for the next. scan reads one row: its
// ordinal and body (NULL when held back) into ord and body, and the rest into
// the member it returns, the body included when there is one.
func readMemberBodies[T any](ctx context.Context, q querier, query string, collectionID int64, ids []int64, maxBytes int, scan func(rows *sql.Rows, ord *int, body *sql.NullString) (T, error)) (MemberBodies[T], error) {
	if len(ids) == 0 {
		return MemberBodies[T]{}, nil
	}
	rows, err := q.QueryContext(ctx, query, collectionID, pq.Array(ids), maxBytes)
	if err != nil {
		return MemberBodies[T]{}, err
	}
	defer rows.Close()
	result := MemberBodies[T]{Read: len(ids)}
	for rows.Next() {
		var (
			ord  int
			body sql.NullString
		)
		row, err := scan(rows.Rows, &ord, &body)
		if err != nil {
			return MemberBodies[T]{}, err
		}
		ref := ord - 1
		if ref >= result.Read {
			continue
		}
		if !body.Valid {
			result.Read = ref
			continue
		}
		result.Members = append(result.Members, BoundMember[T]{Ref: ref, Row: row})
	}
	if err := rows.Err(); err != nil {
		return MemberBodies[T]{}, err
	}
	return result, nil
}

// ReadBodies reads the bodies of the events ids identify, as
// memberBodiesQuery describes, at most maxBytes of them or a single larger
// one.
func (r *eventRepo) ReadBodies(ctx context.Context, calendarID int64, ids []int64, maxBytes int) (MemberBodies[Event], error) {
	defer observeDB(ctx, "events.read_bodies")()
	return readEventBodies(ctx, r.pool, calendarID, ids, maxBytes)
}

func readEventBodies(ctx context.Context, q querier, calendarID int64, ids []int64, maxBytes int) (MemberBodies[Event], error) {
	return readMemberBodies(ctx, q, eventBodiesQuery, calendarID, ids, maxBytes, func(rows *sql.Rows, ord *int, body *sql.NullString) (Event, error) {
		var ev Event
		var dtstart, dtend sql.NullTime
		if err := rows.Scan(ord, body, &ev.ID, &ev.CalendarID, &ev.UID, &ev.ResourceName, &ev.BodySize, &ev.ETag, &ev.LastModified, &dtstart, &dtend, &ev.AllDay); err != nil {
			return Event{}, err
		}
		ev.RawICAL, ev.DTStart, ev.DTEnd = body.String, nullableTime(dtstart), nullableTime(dtend)
		return ev, nil
	})
}

// ReadBodies is eventRepo.ReadBodies for contacts.
func (r *contactRepo) ReadBodies(ctx context.Context, addressBookID int64, ids []int64, maxBytes int) (MemberBodies[Contact], error) {
	defer observeDB(ctx, "contacts.read_bodies")()
	return readMemberBodies(ctx, r.pool, contactBodiesQuery, addressBookID, ids, maxBytes, func(rows *sql.Rows, ord *int, body *sql.NullString) (Contact, error) {
		var c Contact
		if err := rows.Scan(ord, body, &c.ID, &c.AddressBookID, &c.UID, &c.ResourceName, &c.BodySize, &c.ETag, &c.LastModified); err != nil {
			return Contact{}, err
		}
		c.RawVCard = body.String
		return c, nil
	})
}
