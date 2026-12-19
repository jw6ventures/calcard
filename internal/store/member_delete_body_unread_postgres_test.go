package store

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// bodyUnreadDeleteDomain is what the BodyUnread delete tests need of events
// or contacts: a member stored under a name, its state as a metadata read
// pins it, the store's delete over that state, and the table and columns a
// concurrent writer changes it through.
type bodyUnreadDeleteDomain struct {
	name             string
	table            string
	collectionColumn string
	bodyColumn       string
	create           func(t *testing.T, s *Store, collectionID int64, body string) (id int64)
	readState        func(t *testing.T, s *Store, collectionID int64) DAVResourceState
	remove           func(s *Store, collectionID int64, expected DAVResourceState) error
	exists           func(t *testing.T, s *Store, collectionID int64) bool
	newCollection    func(t *testing.T, s *Store) int64
	body             func(variant string) string
}

func bodyUnreadDeleteDomains() []bodyUnreadDeleteDomain {
	ctx := context.Background()
	return []bodyUnreadDeleteDomain{
		{
			name: "event", table: "events", collectionColumn: "calendar_id", bodyColumn: "raw_ical",
			newCollection: func(t *testing.T, s *Store) int64 {
				_, id := newPostgresCalendar(t, s, "unread")
				return id
			},
			body: func(variant string) string { return postgresCalendarObject("member", variant) },
			create: func(t *testing.T, s *Store, calendarID int64, body string) int64 {
				t.Helper()
				event, err := s.Events.Upsert(ctx, Event{CalendarID: calendarID, UID: "member", ResourceName: "member", RawICAL: body, ETag: "original"})
				if err != nil {
					t.Fatal(err)
				}
				return event.ID
			},
			readState: func(t *testing.T, s *Store, calendarID int64) DAVResourceState {
				t.Helper()
				read, err := s.Events.ListMetadataByResourceNames(ctx, calendarID, []string{"member"})
				if err != nil || len(read) != 1 {
					t.Fatalf("metadata read = %+v, %v", read, err)
				}
				return EventDAVResourceState(&read[0])
			},
			remove: func(s *Store, calendarID int64, expected DAVResourceState) error {
				return s.DeleteEventAndState(ctx, calendarID, expected, MemberStatePath(calendarCollectionLockPath(calendarID), "member"), nil)
			},
			exists: func(t *testing.T, s *Store, calendarID int64) bool {
				t.Helper()
				event, err := s.Events.GetByResourceName(ctx, calendarID, "member")
				if err != nil {
					t.Fatal(err)
				}
				return event != nil
			},
		},
		{
			name: "contact", table: "contacts", collectionColumn: "address_book_id", bodyColumn: "raw_vcard",
			newCollection: func(t *testing.T, s *Store) int64 {
				t.Helper()
				user, err := s.Users.UpsertOAuthUser(ctx, "unread", "unread@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: user.ID, Name: "unread"})
				if err != nil {
					t.Fatal(err)
				}
				return book.ID
			},
			body: func(variant string) string {
				return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:member\r\nFN:" + variant + "\r\nEND:VCARD\r\n"
			},
			create: func(t *testing.T, s *Store, bookID int64, body string) int64 {
				t.Helper()
				contact, err := s.Contacts.Upsert(ctx, Contact{AddressBookID: bookID, UID: "member", ResourceName: "member", RawVCard: body, ETag: "original"})
				if err != nil {
					t.Fatal(err)
				}
				return contact.ID
			},
			readState: func(t *testing.T, s *Store, bookID int64) DAVResourceState {
				t.Helper()
				read, err := s.Contacts.ListMetadataByResourceNames(ctx, bookID, []string{"member"})
				if err != nil || len(read) != 1 {
					t.Fatalf("metadata read = %+v, %v", read, err)
				}
				return ContactDAVResourceState(&read[0])
			},
			remove: func(s *Store, bookID int64, expected DAVResourceState) error {
				return s.DeleteContactAndState(ctx, bookID, expected, MemberStatePath(addressBookCollectionLockPath(bookID), "member"), nil)
			},
			exists: func(t *testing.T, s *Store, bookID int64) bool {
				t.Helper()
				contact, err := s.Contacts.GetByResourceName(ctx, bookID, "member")
				if err != nil {
					t.Fatal(err)
				}
				return contact != nil
			},
		},
	}
}

// A delete decided on a member read without its body holds only while the
// row is the one read: not once its body is rewritten under the same entity
// tag, which no writer does but which the modification date every write of
// the row moves still reveals, not once it is rewritten exactly as it was,
// and not once it is removed and stored again as it was, which gives it
// another ID. The store refuses each with ErrResourceStateChanged, as it
// does a state pinned by its body, and the member stays.
func TestPostgres_DeletePinnedBodyUnreadHoldsOnlyForTheStateRead(t *testing.T) {
	for _, d := range bodyUnreadDeleteDomains() {
		for _, tc := range []struct {
			name   string
			change func(pool *sql.DB, collectionID, id int64) error
			want   error
		}{
			{name: "unchanged", change: func(*sql.DB, int64, int64) error { return nil }},
			{
				name: "body rewritten under the same entity tag",
				change: func(pool *sql.DB, _, id int64) error {
					_, err := pool.Exec(`UPDATE `+d.table+` SET `+d.bodyColumn+`=$1 WHERE id=$2`, d.body("rewritten"), id)
					return err
				},
				want: ErrResourceStateChanged,
			},
			{
				name: "rewritten as it was",
				change: func(pool *sql.DB, _, id int64) error {
					_, err := pool.Exec(`UPDATE `+d.table+` SET etag=etag WHERE id=$1`, id)
					return err
				},
				want: ErrResourceStateChanged,
			},
			{
				name: "removed and stored again as it was",
				change: func(pool *sql.DB, _, id int64) error {
					tx, err := pool.Begin()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					columns := d.collectionColumn + `, uid, resource_name, ` + d.bodyColumn + `, etag`
					if _, err := tx.Exec(`CREATE TEMP TABLE kept ON COMMIT DROP AS SELECT `+columns+` FROM `+d.table+` WHERE id=$1`, id); err != nil {
						return err
					}
					if _, err := tx.Exec(`DELETE FROM `+d.table+` WHERE id=$1`, id); err != nil {
						return err
					}
					if _, err := tx.Exec(`INSERT INTO ` + d.table + ` (` + columns + `) SELECT ` + columns + ` FROM kept`); err != nil {
						return err
					}
					return tx.Commit()
				},
				want: ErrResourceStateChanged,
			},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				pool := newPostgresPool(t)
				s := New(pool)
				collectionID := d.newCollection(t, s)
				id := d.create(t, s, collectionID, d.body("original"))
				expected := d.readState(t, s, collectionID)
				if !expected.BodyUnread || expected.RawData != "" || expected.LastModified.IsZero() {
					t.Fatalf("state read without the body = %+v, want it BodyUnread with its modification date", expected)
				}
				if err := tc.change(pool, collectionID, id); err != nil {
					t.Fatalf("change: %v", err)
				}
				err := d.remove(s, collectionID, expected)
				if !errors.Is(err, tc.want) {
					t.Fatalf("delete = %v, want %v", err, tc.want)
				}
				if remains := d.exists(t, s, collectionID); remains != (tc.want != nil) {
					t.Fatalf("member remains = %v after delete = %v", remains, err)
				}
			})
		}
	}
}

// A member stored with an empty body is read without one as it is: its
// metadata state is not BodyUnread, compares its empty body under the lock,
// and the delete over it goes ahead.
func TestPostgres_DeleteMemberStoredWithAnEmptyBodyComparesIt(t *testing.T) {
	for _, d := range bodyUnreadDeleteDomains() {
		t.Run(d.name, func(t *testing.T) {
			pool := newPostgresPool(t)
			s := New(pool)
			collectionID := d.newCollection(t, s)
			if _, err := pool.Exec(`INSERT INTO `+d.table+` (`+d.collectionColumn+`, uid, resource_name, `+d.bodyColumn+`, etag) VALUES ($1, 'member', 'member', '', 'empty')`, collectionID); err != nil {
				t.Fatal(err)
			}
			expected := d.readState(t, s, collectionID)
			if expected.BodyUnread || expected.RawData != "" || !expected.LastModified.IsZero() {
				t.Fatalf("state of an empty body = %+v, want it pinned by that empty body", expected)
			}
			if err := d.remove(s, collectionID, expected); err != nil {
				t.Fatalf("delete = %v", err)
			}
			if d.exists(t, s, collectionID) {
				t.Fatal("member remains")
			}
		})
	}
}
