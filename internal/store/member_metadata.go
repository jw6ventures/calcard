package store

import (
	"context"

	"github.com/lib/pq"
)

// eventMetadataColumns is what a read that answers an event's identity and
// entity tag, without its payload, selects: a REPORT reporting entity tags
// alone, or one that sizes its reads of the bodies it needs before making
// them. The body's octet length stands in for the body; PostgreSQL reads it
// from the stored value's header, so a large or TOASTed object is not
// fetched to measure it. scanEventMetadata reads these columns.
const eventMetadataColumns = `id, calendar_id, uid, resource_name, octet_length(raw_ical), etag, last_modified`

// contactMetadataColumns is eventMetadataColumns for contacts.
const contactMetadataColumns = `id, address_book_id, uid, resource_name, octet_length(raw_vcard), etag, last_modified`

func scanEventMetadata(scan rowScanner) (Event, error) {
	var ev Event
	err := scan(&ev.ID, &ev.CalendarID, &ev.UID, &ev.ResourceName, &ev.BodySize, &ev.ETag, &ev.LastModified)
	return ev, err
}

func scanContactMetadata(scan rowScanner) (Contact, error) {
	var c Contact
	err := scan(&c.ID, &c.AddressBookID, &c.UID, &c.ResourceName, &c.BodySize, &c.ETag, &c.LastModified)
	return c, err
}

// queryMembers runs one member query on q and scans every row it returns.
func queryMembers[T any](ctx context.Context, q querier, query string, scan func(rowScanner) (T, error), args ...any) ([]T, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []T
	for rows.Next() {
		row, err := scan(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

// ListMetadataByResourceNames reads the events the names address, without
// their bodies.
func (r *eventRepo) ListMetadataByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]Event, error) {
	if len(resourceNames) == 0 {
		return []Event{}, nil
	}
	const q = `SELECT ` + eventMetadataColumns + ` FROM events WHERE calendar_id=$1 AND resource_name = ANY($2)`
	defer observeDB(ctx, "events.list_metadata_by_resource_names")()
	return queryMembers(ctx, r.pool, q, scanEventMetadata, calendarID, pq.Array(resourceNames))
}

// ListMetadataForBookPageAfter reads the page ListForBookPageAfter reads,
// without the contacts' bodies.
func (r *contactRepo) ListMetadataForBookPageAfter(ctx context.Context, addressBookID, afterID int64, limit int) ([]Contact, error) {
	if limit <= 0 {
		return []Contact{}, nil
	}
	// The collection equality scopes the read and the row comparison pins the
	// keyset index; ListForCalendarPageAfter carries why neither may be dropped.
	const q = `SELECT ` + contactMetadataColumns + ` FROM contacts WHERE address_book_id=$1 AND (address_book_id, id) > ($1, $2) ORDER BY address_book_id ASC, id ASC LIMIT $3`
	defer observeDB(ctx, "contacts.list_metadata_for_book_page_after")()
	return queryMembers(ctx, r.pool, q, scanContactMetadata, addressBookID, afterID, limit)
}

// ListMetadataByResourceNames reads the contacts the names address, without
// their bodies.
func (r *contactRepo) ListMetadataByResourceNames(ctx context.Context, addressBookID int64, resourceNames []string) ([]Contact, error) {
	if len(resourceNames) == 0 {
		return []Contact{}, nil
	}
	const q = `SELECT ` + contactMetadataColumns + ` FROM contacts WHERE address_book_id=$1 AND resource_name = ANY($2)`
	defer observeDB(ctx, "contacts.list_metadata_by_resource_names")()
	return queryMembers(ctx, r.pool, q, scanContactMetadata, addressBookID, pq.Array(resourceNames))
}

// ListMetadataByUIDs reads the contacts holding the UIDs, without their
// bodies.
func (r *contactRepo) ListMetadataByUIDs(ctx context.Context, addressBookID int64, uids []string) ([]Contact, error) {
	if len(uids) == 0 {
		return []Contact{}, nil
	}
	const q = `SELECT ` + contactMetadataColumns + ` FROM contacts WHERE address_book_id=$1 AND uid = ANY($2)`
	defer observeDB(ctx, "contacts.list_metadata_by_uids")()
	return queryMembers(ctx, r.pool, q, scanContactMetadata, addressBookID, pq.Array(uids))
}
