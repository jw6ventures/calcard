package store

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

// The state of an event a metadata read returned, its body unread and its
// size known, pins the body by the row's ID, entity tag and modification date
// as the contact state does. A body read with the event, empty or not, is
// still pinned as read and compared, with the modification date left unpinned
// as before.
func TestEventDAVResourceStatePinsAnUnreadBodyByItsValidators(t *testing.T) {
	modified := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		event Event
		want  DAVResourceState
	}{
		{
			name:  "metadata read",
			event: Event{ID: 3, UID: "u", ResourceName: "n", ETag: "e", BodySize: 512, LastModified: modified},
			want:  DAVResourceState{Exists: true, ID: 3, UID: "u", ResourceName: "n", ETag: "e", LastModified: modified, BodyUnread: true},
		},
		{
			name:  "body read",
			event: Event{ID: 3, UID: "u", ResourceName: "n", ETag: "e", RawICAL: "BODY", LastModified: modified},
			want:  DAVResourceState{Exists: true, ID: 3, UID: "u", ResourceName: "n", ETag: "e", RawData: "BODY"},
		},
		{
			name:  "stored empty body",
			event: Event{ID: 3, UID: "u", ResourceName: "n", ETag: "e", LastModified: modified},
			want:  DAVResourceState{Exists: true, ID: 3, UID: "u", ResourceName: "n", ETag: "e"},
		},
		{
			name:  "legacy name",
			event: Event{ID: 3, UID: "u", ETag: "e", BodySize: 1, LastModified: modified},
			want:  DAVResourceState{Exists: true, ID: 3, UID: "u", ResourceName: "u", ETag: "e", LastModified: modified, BodyUnread: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := EventDAVResourceState(&tc.event); got != tc.want {
				t.Errorf("EventDAVResourceState(%+v) = %+v, want %+v", tc.event, got, tc.want)
			}
		})
	}
	if got := EventDAVResourceState(nil); got != (DAVResourceState{}) {
		t.Errorf("EventDAVResourceState(nil) = %+v, want the absent state", got)
	}
}

// A delete of a member pinned BodyUnread locks the member's row without its
// body: the locked read selects the body's length in its place, however large
// the body, and the delete goes ahead on the identity and validators pinned.
func TestStoreDeleteMemberPinnedBodyUnreadLocksTheRowWithoutItsBody(t *testing.T) {
	modified := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const bodySize = 256 << 10
	expectStateCleared := func(mock sqlmock.Sqlmock, resourcePath string) {
		for _, table := range []string{"locks", "acl_entries", "dav_dead_properties"} {
			mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM ` + table + ` WHERE resource_path=$1`)).
				WithArgs(resourcePath).WillReturnResult(sqlmock.NewResult(0, 0))
		}
	}

	t.Run("event", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		const resourcePath = "/dav/calendars/7/event"
		mock.ExpectBegin()
		expectMemberACLRead(mock, resourcePath)
		expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/7": true})
		expectMemberACLRead(mock, resourcePath)
		expectDAVObjectIdentityLocks(mock, "calendar-object", 7, "event", "event-uid")
		expectCollectionRowLock(mock, "calendars", 7)
		mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, octet_length(raw_ical), etag, last_modified FROM events WHERE calendar_id=$1 AND resource_name=$2 FOR UPDATE`)).
			WithArgs(int64(7), "event").
			WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "octet_length", "etag", "last_modified"}).
				AddRow(int64(10), int64(7), "event-uid", "event", bodySize, "etag", modified))
		mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE id=$1`)).WithArgs(int64(10)).WillReturnResult(sqlmock.NewResult(0, 1))
		expectStateCleared(mock, resourcePath)
		mock.ExpectCommit()

		read := Event{ID: 10, CalendarID: 7, UID: "event-uid", ResourceName: "event", ETag: "etag", BodySize: bodySize, LastModified: modified}
		if err := New(db).DeleteEventAndState(context.Background(), 7, EventDAVResourceState(&read), resourcePath, nil); err != nil {
			t.Fatalf("DeleteEventAndState() = %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("sql expectations: %v", err)
		}
	})

	t.Run("contact", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		const resourcePath = "/dav/addressbooks/5/card"
		mock.ExpectBegin()
		expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/addressbooks": false, "/dav/addressbooks/5": true})
		expectDAVObjectIdentityLocks(mock, "contact-object", 5, "card", "card-uid")
		expectCollectionRowLock(mock, "address_books", 5)
		mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, address_book_id, uid, resource_name, octet_length(raw_vcard), etag, last_modified FROM contacts WHERE address_book_id=$1 AND resource_name=$2 FOR UPDATE`)).
			WithArgs(int64(5), "card").
			WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "octet_length", "etag", "last_modified"}).
				AddRow(int64(10), int64(5), "card-uid", "card", bodySize, "etag", modified))
		mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE id=$1`)).WithArgs(int64(10)).WillReturnResult(sqlmock.NewResult(0, 1))
		expectStateCleared(mock, resourcePath)
		mock.ExpectCommit()

		read := Contact{ID: 10, AddressBookID: 5, UID: "card-uid", ResourceName: "card", ETag: "etag", BodySize: bodySize, LastModified: modified}
		if err := New(db).DeleteContactAndState(context.Background(), 5, ContactDAVResourceState(&read), resourcePath, nil); err != nil {
			t.Fatalf("DeleteContactAndState() = %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("sql expectations: %v", err)
		}
	})
}

// A delete pinned BodyUnread on an event whose row, locked without its body,
// carries another modification date is refused as a changed state, as one
// pinned by its body is when the body differs.
func TestStoreDeleteEventPinnedBodyUnreadRefusesAnotherModificationDate(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	modified := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const resourcePath = "/dav/calendars/7/event"
	mock.ExpectBegin()
	expectMemberACLRead(mock, resourcePath)
	expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/7": true})
	expectMemberACLRead(mock, resourcePath)
	expectDAVObjectIdentityLocks(mock, "calendar-object", 7, "event", "event-uid")
	expectCollectionRowLock(mock, "calendars", 7)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, octet_length(raw_ical), etag, last_modified FROM events WHERE calendar_id=$1 AND resource_name=$2 FOR UPDATE`)).
		WithArgs(int64(7), "event").
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "octet_length", "etag", "last_modified"}).
			AddRow(int64(10), int64(7), "event-uid", "event", 64, "etag", modified.Add(time.Microsecond)))
	mock.ExpectRollback()

	read := Event{ID: 10, CalendarID: 7, UID: "event-uid", ResourceName: "event", ETag: "etag", BodySize: 64, LastModified: modified}
	err = New(db).DeleteEventAndState(context.Background(), 7, EventDAVResourceState(&read), resourcePath, nil)
	if !errors.Is(err, ErrResourceStateChanged) {
		t.Fatalf("DeleteEventAndState() = %v, want ErrResourceStateChanged", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}
