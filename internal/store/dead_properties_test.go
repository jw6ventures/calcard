package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
)

func TestDeadPropertyRepositoryListsResourcesInOneQuery(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	now := time.Now().UTC()
	paths := []string{"/dav/calendars/1", "/dav/calendars/1/event"}
	mock.ExpectQuery(`FROM dav_dead_properties`).
		WithArgs(pq.Array(paths)).
		WillReturnRows(sqlmock.NewRows([]string{"resource_path", "namespace_uri", "local_name", "inner_xml", "lang", "created_at", "updated_at"}).
			AddRow(paths[0], "urn:test", "collection", "value", "", now, now).
			AddRow(paths[1], "urn:test", "object", "<x>value</x>", "de", now, now))

	properties, err := (&deadPropertyRepo{pool: dbPool{db: db}}).ListByResources(context.Background(), paths)
	if err != nil {
		t.Fatalf("ListByResources() error = %v", err)
	}
	if len(properties) != 2 || properties[1].InnerXML != "<x>value</x>" || properties[0].Lang != "" || properties[1].Lang != "de" {
		t.Fatalf("ListByResources() = %#v", properties)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// Only the last mutation of each property is written, which leaves what
// applying every one in order would.
func TestDeadPropertyRepositoryWritesTheLastMutationOfEachProperty(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	resourcePath := "/dav/addressbooks/5/alice"
	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                      false,
		"/dav/addressbooks":         false,
		"/dav/addressbooks/5":       true,
		"/dav/addressbooks/5/alice": true,
	})
	expectDeadPropertyUsage(mock, resourcePath, 0, 0)
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM dav_dead_properties WHERE resource_path=$1 AND namespace_uri=$2 AND local_name=$3`)).
		WithArgs(resourcePath, "urn:test", "dropped").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`INSERT INTO dav_dead_properties`).
		WithArgs(resourcePath, "urn:test", "note", "last", "de").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err = (&deadPropertyRepo{pool: dbPool{db: db}}).Apply(context.Background(), resourcePath, []DeadPropertyMutation{
		{NamespaceURI: "urn:test", LocalName: "note", InnerXML: "first", Lang: "en"},
		{NamespaceURI: "urn:test", LocalName: "dropped", InnerXML: "set, then removed"},
		{NamespaceURI: "urn:test", LocalName: "note", Remove: true},
		{NamespaceURI: "urn:test", LocalName: "dropped", Remove: true},
		{NamespaceURI: "urn:test", LocalName: "note", InnerXML: "last", Lang: "de"},
	})
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// expectDeadPropertyUsage expects the per-resource quota reads of path's
// dead properties (applyDeadPropertyMutationsTx), answering count and bytes
// and storing none of the properties the write names.
func expectDeadPropertyUsage(mock sqlmock.Sqlmock, path string, count, bytes int64) {
	mock.ExpectQuery(`SELECT COUNT\(\*\), COALESCE\(SUM\(octet_length`).
		WithArgs(path).
		WillReturnRows(sqlmock.NewRows([]string{"count", "bytes"}).AddRow(count, bytes))
	mock.ExpectQuery(`SELECT d\.namespace_uri, d\.local_name, octet_length`).
		WillReturnRows(sqlmock.NewRows([]string{"namespace_uri", "local_name", "size"}))
}

// A request may repeat a property, and name many under one long namespace,
// far more often than a resource may store them; the size lookup asks for
// each property once and sends each namespace once, so its arguments stay
// within the size of the request instead of multiplying the namespace by
// every mention.
func TestExistingDeadPropertySizesAsksForEachPropertyOnce(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()
	ns := strings.Repeat("n", 1000)
	var mutations []DeadPropertyMutation
	for range 1000 {
		mutations = append(mutations, DeadPropertyMutation{NamespaceURI: ns, LocalName: "p", InnerXML: "v"})
	}
	mutations = append(mutations, DeadPropertyMutation{NamespaceURI: ns, LocalName: "q"}, DeadPropertyMutation{NamespaceURI: "urn:x", LocalName: "p"})
	mock.ExpectQuery(`SELECT d\.namespace_uri, d\.local_name, octet_length`).
		WithArgs("/dav/calendars/1", "{1,1,2}", `{"p","q","p"}`, `{"`+ns+`","urn:x"}`).
		WillReturnRows(sqlmock.NewRows([]string{"namespace_uri", "local_name", "size"}).AddRow(ns, "p", int64(len(ns)+2)))

	existing, err := existingDeadPropertySizesTx(context.Background(), db, "/dav/calendars/1", mutations)
	if err != nil {
		t.Fatalf("existingDeadPropertySizesTx() error = %v", err)
	}
	if len(existing) != 1 || existing[QName{NamespaceURI: ns, LocalName: "p"}] != int64(len(ns)+2) {
		t.Fatalf("existing = %v, want the one stored property", existing)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestPatchCalendarPropertiesRollsBackLiveChangeWhenDeadPropertyFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	read := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
	mock.ExpectBegin()
	expectCollectionNamingRead(mock, "calendars", 5, "")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/5": true,
		collectionSegmentLockPath(CollectionKindCalendar, "Renamed"): true,
	})
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET name=$1, name_lang=$2, description=$3, description_lang=$4, timezone=$5, color=$6, updated_at=NOW() WHERE id=$7 AND name=$8 AND name_lang IS NOT DISTINCT FROM $9 AND description IS NOT DISTINCT FROM $10 AND description_lang IS NOT DISTINCT FROM $11 AND timezone IS NOT DISTINCT FROM $12 AND color IS NOT DISTINCT FROM $13 AND ($14::timestamptz IS NULL OR updated_at=$14)`)).
		WithArgs("Renamed", nil, nil, nil, nil, nil, int64(5), "Calendar", nil, nil, nil, nil, nil, read).
		WillReturnResult(sqlmock.NewResult(0, 1))
	expectDeadPropertyUsage(mock, "/dav/calendars/5", 0, 0)
	mock.ExpectExec(`INSERT INTO dav_dead_properties`).
		WithArgs("/dav/calendars/5", "urn:test", "note", "value", "").
		WillReturnError(errors.New("dead property write failed"))
	mock.ExpectRollback()

	err = st.PatchCalendarProperties(context.Background(), 5, CalendarPatchBase{Properties: CalendarProperties{Name: "Calendar"}, UpdatedAt: &read}, CalendarProperties{Name: "Renamed"}, "/dav/calendars/5", []DeadPropertyMutation{{NamespaceURI: "urn:test", LocalName: "note", InnerXML: "value"}}, nil, nil)
	if err == nil {
		t.Fatal("PatchCalendarProperties() error = nil, want rollback error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// A collection's properties are patched only over the collection state the
// request read, its updated_at, which its sync token carries. An UPDATE
// guarded by it that finds the row moved by another write fails with
// ErrResourceStateChanged, so the request reads the collection again; one
// that finds no row fails with ErrNotFound. Neither writes a dead property.
func TestPatchCollectionPropertiesRequireTheStateTheyRead(t *testing.T) {
	read := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
	dead := []DeadPropertyMutation{{NamespaceURI: "urn:test", LocalName: "note", InnerXML: "value"}}
	description := "changed"
	for _, collection := range []struct {
		name, table, parent, path, update, segmentLock string
		id                                             int64
		args                                           []driver.Value
		patch                                          func(*Store) error
	}{
		{
			name: "calendar", table: "calendars", parent: "/dav/calendars", path: "/dav/calendars/5", id: 5,
			segmentLock: collectionSegmentLockPath(CollectionKindCalendar, "Renamed"),
			update:      `UPDATE calendars SET name=$1, name_lang=$2, description=$3, description_lang=$4, timezone=$5, color=$6, updated_at=NOW() WHERE id=$7 AND name=$8 AND name_lang IS NOT DISTINCT FROM $9 AND description IS NOT DISTINCT FROM $10 AND description_lang IS NOT DISTINCT FROM $11 AND timezone IS NOT DISTINCT FROM $12 AND color IS NOT DISTINCT FROM $13 AND ($14::timestamptz IS NULL OR updated_at=$14)`,
			args:        []driver.Value{"Renamed", nil, nil, nil, nil, nil, int64(5), "Calendar", nil, nil, nil, nil, nil, read},
			patch: func(st *Store) error {
				return st.PatchCalendarProperties(context.Background(), 5, CalendarPatchBase{Properties: CalendarProperties{Name: "Calendar"}, UpdatedAt: &read}, CalendarProperties{Name: "Renamed"}, "/dav/calendars/5", dead, nil, nil)
			},
		},
		{
			// A PROPPATCH sets an address book's display name, never its name,
			// so it takes no naming lock.
			name: "address book", table: "address_books", parent: "/dav/addressbooks", path: "/dav/addressbooks/6", id: 6,
			update: `UPDATE address_books SET display_name=$1, display_name_lang=$2, description=$3, description_lang=$4, updated_at=NOW() WHERE id=$5 AND display_name IS NOT DISTINCT FROM $6 AND display_name_lang IS NOT DISTINCT FROM $7 AND description IS NOT DISTINCT FROM $8 AND description_lang IS NOT DISTINCT FROM $9 AND ($10::timestamptz IS NULL OR updated_at=$10)`,
			args:   []driver.Value{"Contacts", nil, description, nil, int64(6), nil, nil, nil, nil, read},
			patch: func(st *Store) error {
				displayName := "Contacts"
				return st.PatchAddressBookProperties(context.Background(), 6, AddressBookPatchBase{UpdatedAt: &read}, AddressBookProperties{DisplayName: &displayName, Description: &description}, "/dav/addressbooks/6", dead, nil, nil)
			},
		},
	} {
		for _, tc := range []struct {
			name    string
			present bool
			want    error
		}{
			{name: "moved since it was read", present: true, want: ErrResourceStateChanged},
			{name: "removed", present: false, want: ErrNotFound},
		} {
			t.Run(collection.name+"/"+tc.name, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				if err != nil {
					t.Fatalf("sqlmock.New() error = %v", err)
				}
				defer db.Close()
				mock.ExpectBegin()
				if collection.table == "calendars" {
					expectCollectionNamingRead(mock, "calendars", collection.id, "")
				}
				locks := map[string]bool{"/dav": false, collection.parent: false, collection.path: true}
				if collection.segmentLock != "" {
					locks[collection.segmentLock] = true
				}
				expectDAVPathLocks(mock, locks)
				mock.ExpectExec(regexp.QuoteMeta(collection.update)).
					WithArgs(collection.args...).
					WillReturnResult(sqlmock.NewResult(0, 0))
				rows := sqlmock.NewRows([]string{"present"})
				if tc.present {
					rows.AddRow(1)
				}
				mock.ExpectQuery(regexp.QuoteMeta(`SELECT 1 FROM ` + collection.table + ` WHERE id=$1`)).
					WithArgs(collection.id).
					WillReturnRows(rows)
				mock.ExpectRollback()

				if err := collection.patch(New(db)); !errors.Is(err, tc.want) {
					t.Fatalf("patch error = %v, want %v", err, tc.want)
				}
				if err := mock.ExpectationsWereMet(); err != nil {
					t.Fatalf("sql expectations: %v", err)
				}
			})
		}
	}
}

// A property update whose If header held through a lock token is written only
// while that token still names an active lock on the resource the header
// matched it against: one UNLOCKed after the request evaluated the header
// fails the update with ErrLockTokenWithdrawn once the transaction holds the
// path locks, before anything is written, so the request evaluates the header
// again; one still held lets the update commit. A resource the header named
// but the update does not write is held shared, with its ancestors, so it
// excludes the UNLOCK of a lock covering it and nothing else, and another
// principal's lock on it refuses nothing.
func TestPatchCalendarPropertiesRequiresTheLockTokensItsIfHeaderHeldThrough(t *testing.T) {
	const token = "opaquelocktoken:held"
	read := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
	dead := []DeadPropertyMutation{{NamespaceURI: "urn:test", LocalName: "note", InnerXML: "value"}}
	lockColumns := []string{"token", "resource_path", "user_id", "depth", "expires_at"}
	active := time.Now().Add(time.Hour)
	onCalendar := []LockPrecondition{NewLockPrecondition("/dav/calendars/5"), NewLockTokenRequirement("/dav/calendars/5", []string{token})}
	onCalendar[0].Tokens = []string{token}
	onOther := []LockPrecondition{NewLockPrecondition("/dav/calendars/5"), NewLockTokenRequirement("/dav/calendars/7/other", []string{token})}
	renamed := collectionSegmentLockPath(CollectionKindCalendar, "Renamed")
	calendarLocks := map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, renamed: true}
	otherLocks := map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, "/dav/calendars/7": false, "/dav/calendars/7/other": false, renamed: true}
	otherLookups := []string{"/dav/calendars/5", "/dav/calendars", "/dav", "/dav/calendars/7/other", "/dav/calendars/7"}

	for _, tc := range []struct {
		name          string
		preconditions []LockPrecondition
		pathLocks     map[string]bool
		lookups       []string
		locks         *sqlmock.Rows
		want          error
	}{
		{name: "unlocked", preconditions: onCalendar, pathLocks: calendarLocks, lookups: onCalendar[0].LookupPaths,
			locks: sqlmock.NewRows(lockColumns), want: ErrLockTokenWithdrawn},
		{name: "held", preconditions: onCalendar, pathLocks: calendarLocks, lookups: onCalendar[0].LookupPaths,
			locks: sqlmock.NewRows(lockColumns).AddRow(token, "/dav/calendars/5", int64(0), "0", active)},
		{name: "other resource unlocked", preconditions: onOther, pathLocks: otherLocks, lookups: otherLookups,
			locks: sqlmock.NewRows(lockColumns).AddRow("opaquelocktoken:foreign", "/dav/calendars/7/other", int64(0), "0", active), want: ErrLockTokenWithdrawn},
		{name: "other resource held beside another principal's lock", preconditions: onOther, pathLocks: otherLocks, lookups: otherLookups,
			locks: sqlmock.NewRows(lockColumns).
				AddRow("opaquelocktoken:foreign", "/dav/calendars/7/other", int64(0), "0", active).
				AddRow(token, "/dav/calendars/7", int64(0), "infinity", active)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New() error = %v", err)
			}
			defer db.Close()
			mock.ExpectBegin()
			expectCollectionNamingRead(mock, "calendars", 5, "")
			expectDAVPathLocks(mock, tc.pathLocks)
			mock.ExpectQuery(regexp.QuoteMeta(`SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`)).
				WithArgs(pq.Array(tc.lookups)).
				WillReturnRows(tc.locks)
			if tc.want == nil {
				mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET name=$1, name_lang=$2, description=$3, description_lang=$4, timezone=$5, color=$6, updated_at=NOW() WHERE id=$7 AND name=$8 AND name_lang IS NOT DISTINCT FROM $9 AND description IS NOT DISTINCT FROM $10 AND description_lang IS NOT DISTINCT FROM $11 AND timezone IS NOT DISTINCT FROM $12 AND color IS NOT DISTINCT FROM $13 AND ($14::timestamptz IS NULL OR updated_at=$14)`)).
					WithArgs("Renamed", nil, nil, nil, nil, nil, int64(5), "Calendar", nil, nil, nil, nil, nil, read).
					WillReturnResult(sqlmock.NewResult(0, 1))
				expectDeadPropertyUsage(mock, "/dav/calendars/5", 0, 0)
				mock.ExpectExec(`INSERT INTO dav_dead_properties`).
					WithArgs("/dav/calendars/5", "urn:test", "note", "value", "").
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}

			err = New(db).PatchCalendarProperties(context.Background(), 5, CalendarPatchBase{Properties: CalendarProperties{Name: "Calendar"}, UpdatedAt: &read}, CalendarProperties{Name: "Renamed"}, "/dav/calendars/5", dead, tc.preconditions, nil)
			if !errors.Is(err, tc.want) {
				t.Fatalf("PatchCalendarProperties() error = %v, want %v", err, tc.want)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("sql expectations: %v", err)
			}
		})
	}
}

func TestMigrationContainsDeadPropertyAndScopedACLIndexes(t *testing.T) {
	contents, err := os.ReadFile("../../migrations/v1.2.0.sql")
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	sql := string(contents)
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS dav_dead_properties",
		"PRIMARY KEY (resource_path, namespace_uri, local_name)",
		"ON acl_entries (resource_path, principal_href)",
		"ADD COLUMN IF NOT EXISTS object_acl_path",
		"UPDATE application SET value = 'v1.2.0'",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("migration missing %q", required)
		}
	}
}

func TestEventRepositoryUsesPrecomputedWriteMetadata(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	now := time.Now().UTC()
	dtstart := time.Date(2026, 7, 20, 15, 0, 0, 0, time.UTC)
	dtend := dtstart.Add(time.Hour)
	recurrenceUntil := dtend.Add(48 * time.Hour)
	summary := "precomputed summary"
	raw := "not reparsed because DAV already validated it"
	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/7": true,
	})
	expectCollectionRowLock(mock, "calendars", 7)
	expectCreatedEventStateCleared(mock, 7, "event", "event", false)
	mock.ExpectQuery(`INSERT INTO events`).
		WithArgs(int64(7), "event", "event", raw, "etag", summary, nil, nil, dtstart, dtend, false, dtstart, recurrenceUntil).
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}).
			AddRow(int64(1), int64(7), "event", "event", raw, "etag", summary, nil, nil, dtstart, dtend, false, now))
	mock.ExpectCommit()

	created, err := (&eventRepo{pool: dbPool{db: db}}).Upsert(context.Background(), Event{
		CalendarID:    7,
		UID:           "event",
		RawICAL:       raw,
		ETag:          "etag",
		WriteMetadata: &EventWriteMetadata{Summary: &summary, DTStart: &dtstart, DTEnd: &dtend, RecurrenceStart: &dtstart, RecurrenceUntil: &recurrenceUntil},
	})
	if err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	if created.Summary == nil || *created.Summary != summary {
		t.Fatalf("Upsert() = %#v", created)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestACLRepositoryListsOnlyScopedResourcesAndPrincipals(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	paths := []string{"/dav/calendars/1", "/dav/calendars/1/event"}
	principals := []string{"DAV:all", "/dav/principals/2/"}
	now := time.Now().UTC()
	mock.ExpectQuery(`resource_path = ANY\(\$1\) AND principal_href = ANY\(\$2\)`).
		WithArgs(pq.Array(paths), pq.Array(principals)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "resource_path", "principal_href", "is_grant", "privilege", "ace_order", "created_at"}).
			AddRow(int64(1), paths[1], principals[1], true, "read", 0, now))

	entries, err := (&aclRepo{pool: dbPool{db: db}}).ListByResourcesAndPrincipals(context.Background(), paths, principals)
	if err != nil {
		t.Fatalf("ListByResourcesAndPrincipals() error = %v", err)
	}
	if len(entries) != 1 || entries[0].ResourcePath != paths[1] {
		t.Fatalf("ListByResourcesAndPrincipals() = %#v", entries)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestContactRepositoryListsKeysetPage(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	now := time.Now().UTC()
	mock.ExpectQuery(`FROM contacts WHERE address_book_id=\$1 AND \(address_book_id, id\) > \(\$1, \$2\) ORDER BY address_book_id ASC, id ASC LIMIT \$3`).
		WithArgs(int64(5), int64(100), 256).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(101), int64(5), "alice", "alice", "BEGIN:VCARD\r\nEND:VCARD\r\n", "etag", "Alice", "alice@example.com", nil, now))

	contacts, err := (&contactRepo{pool: dbPool{db: db}}).ListForBookPageAfter(context.Background(), 5, 100, 256)
	if err != nil {
		t.Fatalf("ListForBookPageAfter() error = %v", err)
	}
	if len(contacts) != 1 || contacts[0].ID != 101 {
		t.Fatalf("ListForBookPageAfter() = %#v", contacts)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestAddressBookRepositoryListsCollectionAndObjectAccessibleBooks(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	now := time.Now().UTC()
	mock.ExpectQuery(`(?s)FROM address_books b.*SELECT a\.is_grant.*ORDER BY a\.ace_order, a\.id.*JOIN contacts c.*c\.object_acl_path=g0\.resource_path\b.*SELECT a\.is_grant.*ORDER BY a\.ace_order, a\.id`).
		WithArgs(int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "display_name", "display_name_lang", "description", "description_lang", "ctag", "created_at", "updated_at"}).
			AddRow(int64(5), int64(9), "Shared", nil, nil, nil, nil, int64(2), now, now))

	books, err := (&addressBookRepo{pool: dbPool{db: db}}).ListAccessible(context.Background(), 4)
	if err != nil {
		t.Fatalf("ListAccessible() error = %v", err)
	}
	if len(books) != 1 || books[0].ID != 5 {
		t.Fatalf("ListAccessible() = %#v", books)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreCopyContactAndStateCopiesDeadPropertiesAndClearsDestinationState(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	raw := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n"
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/2": true,
		"/dav/addressbooks/3": true,
	})
	for _, key := range []string{"contact-object:2:name:alice", "contact-object:2:uid:alice", "contact-object:3:name:copied", "contact-object:3:uid:alice"} {
		mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock(hashtext($1))`)).WithArgs(key).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	expectCollectionRowLock(mock, "address_books", 2)
	expectCollectionRowLock(mock, "address_books", 3)
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(2), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(2), "alice", "alice", raw, "old-etag", "Alice", "alice@example.com", nil, now))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(3), "copied").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(12), int64(3), "alice", "copied", raw, "destination-etag", "Alice", "alice@example.com", nil, now))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND uid=\$2 FOR UPDATE`).
		WithArgs(int64(3), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(12), int64(3), "alice", "copied", raw, "destination-etag", "Alice", "alice@example.com", nil, now))
	mock.ExpectQuery(`SELECT m.from_path`).
		WithArgs(`{"/dav/addressbooks/2/alice"}`, MaxDeadPropertiesPerResource, MaxDeadPropertyBytesPerResource, MaxDeadPropertyNameBytes).
		WillReturnRows(sqlmock.NewRows([]string{"from_path"}))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE id=$1`)).WithArgs(int64(12)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`INSERT INTO contacts`).
		WithArgs(int64(3), "alice", "copied", raw, "new-etag", "Alice", "alice@example.com", nil).
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(11), int64(3), "alice", "copied", raw, "new-etag", "Alice", "alice@example.com", nil, now))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path=$1`)).WithArgs("/dav/addressbooks/3/copied").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM dav_dead_properties WHERE resource_path=$1`)).WithArgs("/dav/addressbooks/3/copied").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`INSERT INTO dav_dead_properties`).
		WithArgs("/dav/addressbooks/3/copied", "/dav/addressbooks/2/alice").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND resource_name=$3`)).
		WithArgs("contact", int64(3), "copied").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	copied, err := st.CopyContactAndState(context.Background(), 2, 3, "alice", "copied", "new-etag", "/dav/addressbooks/2/alice", "/dav/addressbooks/3/copied", "alice", ContactTransferExpectation{Source: DAVResourceState{Exists: true, UID: "alice", ResourceName: "alice", ETag: "old-etag", RawData: raw}, Destination: DAVResourceState{Exists: true, UID: "alice", ResourceName: "copied", ETag: "destination-etag", RawData: raw}, Overwrite: true}, nil)
	if err != nil {
		t.Fatalf("CopyContactAndState() error = %v", err)
	}
	if copied == nil || copied.AddressBookID != 3 || copied.ResourceName != "copied" {
		t.Fatalf("CopyContactAndState() = %#v", copied)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreCopyContactAndStateRejectsLateDestinationUIDConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	raw := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n"
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/2": true,
		"/dav/addressbooks/3": true,
	})
	for _, key := range []string{"contact-object:2:name:alice", "contact-object:2:uid:alice", "contact-object:3:name:copied", "contact-object:3:uid:alice"} {
		mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock(hashtext($1))`)).WithArgs(key).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	expectCollectionRowLock(mock, "address_books", 2)
	expectCollectionRowLock(mock, "address_books", 3)
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(2), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(2), "alice", "alice", raw, "old-etag", "Alice", nil, nil, now))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(3), "copied").WillReturnRows(sqlmock.NewRows(contactColumns))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND uid=\$2 FOR UPDATE`).
		WithArgs(int64(3), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(11), int64(3), "alice", "other-path", raw, "other-etag", "Alice", nil, nil, now))
	mock.ExpectRollback()

	_, err = st.CopyContactAndState(context.Background(), 2, 3, "alice", "copied", "new-etag", "/dav/addressbooks/2/alice", "/dav/addressbooks/3/copied", "", ContactTransferExpectation{Source: DAVResourceState{Exists: true, UID: "alice", ResourceName: "alice", ETag: "old-etag", RawData: raw}, Overwrite: true}, nil)
	if err != ErrConflict {
		t.Fatalf("CopyContactAndState() error = %v, want ErrConflict", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}
