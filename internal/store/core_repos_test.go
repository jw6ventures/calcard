package store

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
)

// expectDAVPathLocks asserts the single batched advisory-lock statement a DAV
// transaction issues. want is the complete lock set spelled out by the test:
// every path the statement must lock, mapped to whether it must be exclusive.
// The statement has to take them in ascending lock-key order.
func expectDAVPathLocks(mock sqlmock.Sqlmock, want map[string]bool) {
	keys, modes := expectedDAVPathLockArrays(want)
	mock.ExpectExec(regexp.QuoteMeta(davPathLockQuery)).
		WithArgs(pq.Array(keys), pq.Array(modes)).
		WillReturnResult(sqlmock.NewResult(0, 1))
}

// expectLockCountBelowUserLimit asserts the count of userID's active locks a
// lock creation makes, answered that the user holds none.
func expectLockCountBelowUserLimit(mock sqlmock.Sqlmock, userID int64) {
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT count(*) FROM locks WHERE user_id = $1 AND expires_at > clock_timestamp()`)).
		WithArgs(userID).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
}

// expectACLInsert asserts the one statement that stores an ACL of entries all
// of ACE order 0, given by their columns.
func expectACLInsert(mock sqlmock.Sqlmock, resourcePath string, principals []string, grants []bool, privileges []string, createdAt any) {
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order, created_at)`)).
		WithArgs(resourcePath, pq.Array(principals), pq.Array(grants), pq.Array(privileges), pq.Array(make([]int64, len(principals))), createdAt).
		WillReturnResult(sqlmock.NewResult(0, int64(len(principals))))
}

// firstCreatedAt matches the created_at array of an ACL insert whose first
// entry was created at the given time.
type firstCreatedAt time.Time

func (want firstCreatedAt) Match(value driver.Value) bool {
	array, ok := value.(string)
	return ok && strings.HasPrefix(array, `{"`+time.Time(want).Format(time.RFC3339Nano)+`"`)
}

// expectCalendarRenameLocks asserts the start of the transaction a write
// giving the calendar at collectionPath, which carries no name yet, the name
// name runs in: its names read, its path and the new name's naming lock taken
// exclusively, the roots above it shared, and its names read again.
func expectCalendarRenameLocks(mock sqlmock.Sqlmock, collectionPath, name string) {
	table, id, _ := collectionOfPath(collectionPath)
	mock.ExpectBegin()
	expectCollectionNamingRead(mock, table, id, "")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav": false, path.Dir(collectionPath): false, collectionPath: true,
		collectionSegmentLockPath(CollectionKindCalendar, name): true,
	})
	expectCollectionNamingRead(mock, table, id, "")
}

// expectMemberACLRead asserts the read of whether a member a write moves or
// removes, at one of paths, carries ACL entries, answered that none does.
func expectMemberACLRead(mock sqlmock.Sqlmock, paths ...string) {
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT EXISTS (SELECT 1 FROM acl_entries WHERE resource_path = ANY($1))`)).
		WithArgs(pq.Array(paths)).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
}

// expectCollectionNamingRead asserts the read of the name, and for a calendar
// the slug, of the collection id in table that a write holding its naming
// locks makes: the collection is named name, or is not there when name is
// empty.
func expectCollectionNamingRead(mock sqlmock.Sqlmock, table string, id int64, name string) {
	query, columns := `SELECT name FROM address_books WHERE id=$1`, []string{"name"}
	if table == "calendars" {
		query, columns = `SELECT name, slug FROM calendars WHERE id=$1`, []string{"name", "slug"}
	}
	rows := sqlmock.NewRows(columns)
	if name != "" {
		values := []driver.Value{name}
		if table == "calendars" {
			values = append(values, nil)
		}
		rows.AddRow(values...)
	}
	mock.ExpectQuery(regexp.QuoteMeta(query)).WithArgs(id).WillReturnRows(rows)
}

// expectCollectionDeleteLocks asserts the start of the transaction a delete
// of the collection id in table, named name, runs in: its path and naming
// locks taken exclusively, read before and again after they are.
func expectCollectionDeleteLocks(mock sqlmock.Sqlmock, table, kind, collectionPath string, id int64, name string) {
	mock.ExpectBegin()
	expectCollectionNamingRead(mock, table, id, name)
	expectDAVPathLocks(mock, map[string]bool{
		"/dav": false, path.Dir(collectionPath): false, collectionPath: true,
		collectionSegmentLockPath(kind, name): true,
	})
	expectCollectionNamingRead(mock, table, id, name)
}

// expectDAVPathAndIdentityLocks asserts the single statement a member write
// takes its path locks and then its identity locks in: want as
// expectDAVPathLocks spells it, identityKeys in the order they must be taken.
func expectDAVPathAndIdentityLocks(mock sqlmock.Sqlmock, want map[string]bool, identityKeys ...string) {
	keys, modes := expectedDAVPathLockArrays(want)
	mock.ExpectExec(regexp.QuoteMeta(davPathAndIdentityLockQuery)).
		WithArgs(pq.Array(keys), pq.Array(modes), pq.Array(identityKeys)).
		WillReturnResult(sqlmock.NewResult(0, 1))
}

// expectedDAVPathLockArrays are the keys and modes of want in ascending
// lock-key order.
func expectedDAVPathLockArrays(want map[string]bool) ([]int64, []bool) {
	type lock struct {
		key       int64
		exclusive bool
	}
	locks := make([]lock, 0, len(want))
	for lockPath, exclusive := range want {
		locks = append(locks, lock{key: davPathLockKey(lockPath), exclusive: exclusive})
	}
	slices.SortFunc(locks, func(a, b lock) int { return cmp.Compare(a.key, b.key) })
	keys := make([]int64, len(locks))
	modes := make([]bool, len(locks))
	for i, l := range locks {
		keys[i] = l.key
		modes[i] = l.exclusive
	}
	return keys, modes
}

// expectSourceEventRow expects the locked read of the event the transaction
// is to write, as it was stored.
func expectSourceEventRow(mock sqlmock.Sqlmock, calendarID int64, uid, resourceName, raw, etag string) {
	columns := []string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}
	mock.ExpectQuery(`SELECT .* FROM events WHERE calendar_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(calendarID, resourceName).
		WillReturnRows(sqlmock.NewRows(columns).AddRow(int64(10), calendarID, uid, resourceName, raw, etag, nil, nil, nil, nil, nil, false, time.Now()))
}

// expectCollectionRowLock asserts the row lock a member write takes on its
// collection before writing any member.
func expectCollectionRowLock(mock sqlmock.Sqlmock, table string, id int64) {
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT 1 FROM ` + table + ` WHERE id=$1 FOR NO KEY UPDATE`)).
		WithArgs(id).
		WillReturnRows(sqlmock.NewRows([]string{"present"}).AddRow(1))
}

func TestCalendarRepoCreateAndOwnerScopedMutations(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &calendarRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()
	description := "Work"
	timezone := "America/Chicago"
	color := "#00aa00"

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{collectionSegmentLockPath(CollectionKindCalendar, "Primary"): true})
	mock.ExpectQuery(regexp.QuoteMeta(`INSERT INTO calendars (user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at`)).
		WithArgs(int64(4), "Primary", nil, nil, &description, nil, &timezone, &color, nil).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at"}).
			AddRow(int64(10), int64(4), "Primary", nil, nil, description, nil, timezone, color, nil, int64(3), now, now))
	mock.ExpectCommit()

	created, err := repo.Create(context.Background(), Calendar{
		UserID:      4,
		Name:        "Primary",
		Description: &description,
		Timezone:    &timezone,
		Color:       &color,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created.ID != 10 || created.Description == nil || *created.Description != description || created.Color == nil || *created.Color != color {
		t.Fatalf("Create() = %#v", created)
	}

	expectCalendarRenameLocks(mock, "/dav/calendars/10", "Renamed")
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET name=$1, name_lang=CASE WHEN name=$1 THEN name_lang END, description=$2, timezone=$3, color=$4, updated_at=NOW() WHERE id=$5 AND user_id=$6`)).
		WithArgs("Renamed", &description, &timezone, &color, int64(10), int64(4)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	if err := repo.Update(context.Background(), 4, 10, "Renamed", &description, &timezone, &color); err != nil {
		t.Fatalf("Update() error = %v", err)
	}

	expectCalendarRenameLocks(mock, "/dav/calendars/99", "Renamed Again")
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET name=$1, name_lang=CASE WHEN name=$1 THEN name_lang END, updated_at=NOW() WHERE id=$2 AND user_id=$3`)).
		WithArgs("Renamed Again", int64(99), int64(4)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	if err := repo.Rename(context.Background(), 4, 99, "Renamed Again"); err != ErrNotFound {
		t.Fatalf("Rename() error = %v, want ErrNotFound", err)
	}

	expectCollectionDeleteLocks(mock, "calendars", CollectionKindCalendar, "/dav/calendars/99", 99, "Renamed Again")
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM calendars WHERE id=$1 AND user_id=$2`)).
		WithArgs(int64(99), int64(4)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	if err := repo.Delete(context.Background(), 4, 99); err != ErrNotFound {
		t.Fatalf("Delete() error = %v, want ErrNotFound", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestNormalizeCalendarColorOpaqueAddsAlpha(t *testing.T) {
	got, err := NormalizeCalendarColorOpaque(" #22cc88 ")
	if err != nil {
		t.Fatalf("NormalizeCalendarColorOpaque() error = %v", err)
	}
	if got == nil || *got != "#22CC88FF" {
		t.Fatalf("NormalizeCalendarColorOpaque() = %v, want #22CC88FF", got)
	}

	got, err = NormalizeCalendarColorOpaque("#33669980")
	if err != nil {
		t.Fatalf("NormalizeCalendarColorOpaque() error = %v", err)
	}
	if got == nil || *got != "#33669980" {
		t.Fatalf("NormalizeCalendarColorOpaque() = %v, want #33669980", got)
	}
}

func TestCalendarRepoAccessQueriesReturnNilWhenMissing(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &calendarRepo{pool: dbPool{db: db}}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at FROM calendars WHERE id=$1`)).
		WithArgs(int64(404)).
		WillReturnError(sql.ErrNoRows)
	got, err := repo.GetByID(context.Background(), 404)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got != nil {
		t.Fatalf("GetByID() = %#v, want nil", got)
	}

	mock.ExpectQuery(`(?s)`+
		regexp.QuoteMeta(`SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,`)+
		`.*acl_entries.*`+
		regexp.QuoteMeta(`FROM calendars c`)+
		`.*`+
		regexp.QuoteMeta(`WHERE c.id = $1`)).
		WithArgs(int64(12), int64(4)).
		WillReturnError(sql.ErrNoRows)
	accessible, err := repo.GetAccessible(context.Background(), 12, 4)
	if err != nil {
		t.Fatalf("GetAccessible() error = %v", err)
	}
	if accessible != nil {
		t.Fatalf("GetAccessible() = %#v, want nil", accessible)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestCalendarAccessibleReposUseACLs(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	calendarRepo := &calendarRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*acl_entries.*ORDER BY shared, name`).
		WithArgs(int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(1), int64(4), "Owned", nil, nil, nil, nil, nil, nil, nil, int64(1), now, now, "owner@example.com", false, true, true, true, true, true, true, true).
			AddRow(int64(2), int64(9), "Shared", nil, "shared", "Desc", nil, "UTC", "#123456", nil, int64(3), now, now, "other@example.com", true, true, false, false, false, false, true, false))

	accessible, err := calendarRepo.ListAccessible(context.Background(), 4)
	if err != nil {
		t.Fatalf("ListAccessible() error = %v", err)
	}
	if len(accessible) != 2 || accessible[0].Shared || !accessible[0].Editor || !accessible[1].Shared || accessible[1].Editor {
		t.Fatalf("ListAccessible() = %#v", accessible)
	}
	if accessible[1].Slug == nil || *accessible[1].Slug != "shared" || accessible[1].Color == nil || *accessible[1].Color != "#123456" {
		t.Fatalf("ListAccessible() optional fields = %#v", accessible[1])
	}
	if !accessible[1].Privileges.Read || !accessible[1].Privileges.Bind {
		t.Fatalf("ListAccessible() privileges = %#v, want read+bind", accessible[1].Privileges)
	}
	if accessible[1].Privileges.WriteContent || accessible[1].Privileges.Unbind {
		t.Fatalf("ListAccessible() privileges = %#v, unexpected write-content/unbind", accessible[1].Privileges)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestACLAccessSQLUsesFirstMatchingACEOrder(t *testing.T) {
	for name, expression := range map[string]string{
		"calendar": calendarACLBooleanExpr("$1", "read", "all"),
		"object":   calendarEventACLAllowsExpr("$1", "read", "all"),
	} {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(expression, "ORDER BY a.ace_order, a.id") || !strings.Contains(expression, "LIMIT 1") {
				t.Fatalf("ACL SQL does not evaluate the first matching ACE in stored order: %s", expression)
			}
			if strings.Contains(expression, "NOT EXISTS") {
				t.Fatalf("ACL SQL still gives unordered denies global precedence: %s", expression)
			}
		})
	}
}

func TestCalendarAccessibleReposIncludeReadFreeBusyOnlyCalendars(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &calendarRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*WHERE c.id IN \(\s*SELECT owned.id FROM calendars owned WHERE owned.user_id = \$1.*read-free-busy.*ORDER BY shared, name`).
		WithArgs(int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(7), int64(9), "Busy Only", nil, nil, nil, nil, nil, nil, nil, int64(5), now, now, "owner@example.com", true, false, true, false, false, false, false, false))

	accessible, err := repo.ListAccessible(context.Background(), 4)
	if err != nil {
		t.Fatalf("ListAccessible() error = %v", err)
	}
	if len(accessible) != 1 {
		t.Fatalf("ListAccessible() len = %d, want 1", len(accessible))
	}
	if accessible[0].Privileges.Read {
		t.Fatalf("ListAccessible() read = true, want false for free-busy-only access")
	}
	if !accessible[0].Privileges.ReadFreeBusy {
		t.Fatalf("ListAccessible() readFreeBusy = false, want true")
	}
	if accessible[0].Editor {
		t.Fatalf("ListAccessible() editor = true, want false")
	}

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*WHERE c.id = \$1.*read-free-busy.*`).
		WithArgs(int64(7), int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(7), int64(9), "Busy Only", nil, nil, nil, nil, nil, nil, nil, int64(5), now, now, "owner@example.com", true, false, true, false, false, false, false, false))

	got, err := repo.GetAccessible(context.Background(), 7, 4)
	if err != nil {
		t.Fatalf("GetAccessible() error = %v", err)
	}
	if got == nil {
		t.Fatal("GetAccessible() = nil, want calendar access")
	}
	if got.Privileges.Read {
		t.Fatalf("GetAccessible() read = true, want false for free-busy-only access")
	}
	if !got.Privileges.ReadFreeBusy {
		t.Fatalf("GetAccessible() readFreeBusy = false, want true")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestCalendarAccessibleReposIncludeBindOnlyCalendars(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &calendarRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*WHERE c.id IN \(\s*SELECT owned.id FROM calendars owned WHERE owned.user_id = \$1.*bind.*ORDER BY shared, name`).
		WithArgs(int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(8), int64(9), "Inbox", nil, nil, nil, nil, nil, nil, nil, int64(6), now, now, "owner@example.com", true, false, false, false, false, false, true, false))

	accessible, err := repo.ListAccessible(context.Background(), 4)
	if err != nil {
		t.Fatalf("ListAccessible() error = %v", err)
	}
	if len(accessible) != 1 {
		t.Fatalf("ListAccessible() len = %d, want 1", len(accessible))
	}
	if accessible[0].Privileges.Read || accessible[0].Privileges.ReadFreeBusy {
		t.Fatalf("ListAccessible() read privileges = %#v, want none for bind-only access", accessible[0].Privileges)
	}
	if !accessible[0].Privileges.Bind {
		t.Fatalf("ListAccessible() bind = false, want true")
	}
	if accessible[0].Editor {
		t.Fatalf("ListAccessible() editor = true, want false")
	}

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*WHERE c.id = \$1.*bind.*`).
		WithArgs(int64(8), int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(8), int64(9), "Inbox", nil, nil, nil, nil, nil, nil, nil, int64(6), now, now, "owner@example.com", true, false, false, false, false, false, true, false))

	got, err := repo.GetAccessible(context.Background(), 8, 4)
	if err != nil {
		t.Fatalf("GetAccessible() error = %v", err)
	}
	if got == nil {
		t.Fatal("GetAccessible() = nil, want calendar access")
	}
	if got.Privileges.Read || got.Privileges.ReadFreeBusy {
		t.Fatalf("GetAccessible() read privileges = %#v, want none for bind-only access", got.Privileges)
	}
	if !got.Privileges.Bind {
		t.Fatalf("GetAccessible() bind = false, want true")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestCalendarAccessibleReposIncludeObjectGrantedCalendars(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &calendarRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*JOIN events e.*e.object_acl_path = g0.resource_path\b.*ORDER BY shared, name`).
		WithArgs(int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(12), int64(9), "Object Shared", nil, nil, nil, nil, nil, nil, nil, int64(7), now, now, "owner@example.com", true, false, false, false, false, false, false, false))

	accessible, err := repo.ListAccessible(context.Background(), 4)
	if err != nil {
		t.Fatalf("ListAccessible() error = %v", err)
	}
	if len(accessible) != 1 {
		t.Fatalf("ListAccessible() len = %d, want 1", len(accessible))
	}
	if accessible[0].Privileges.HasAny() {
		t.Fatalf("ListAccessible() privileges = %#v, want no collection privileges for object-only grant", accessible[0].Privileges)
	}

	mock.ExpectQuery(`(?s)SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,.*FROM calendars c.*WHERE c.id = \$1.*JOIN events e.*e.object_acl_path = g0.resource_path\b`).
		WithArgs(int64(12), int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at", "owner_email", "shared", "can_read", "can_read_free_busy", "can_write", "can_write_content", "can_write_properties", "can_bind", "can_unbind"}).
			AddRow(int64(12), int64(9), "Object Shared", nil, nil, nil, nil, nil, nil, nil, int64(7), now, now, "owner@example.com", true, false, false, false, false, false, false, false))

	got, err := repo.GetAccessible(context.Background(), 12, 4)
	if err != nil {
		t.Fatalf("GetAccessible() error = %v", err)
	}
	if got == nil {
		t.Fatal("GetAccessible() = nil, want calendar access")
	}
	if got.Privileges.HasAny() {
		t.Fatalf("GetAccessible() privileges = %#v, want no collection privileges for object-only grant", got.Privileges)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventRepoUpsertParsesFieldsAndPagination(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &eventRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()
	dtstart := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	dtend := time.Date(2026, 4, 13, 0, 0, 0, 0, time.UTC)

	rawICAL := "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test-uid\r\nSUMMARY:Planning Day\r\nDTSTART;VALUE=DATE:20260412\r\nDTEND;VALUE=DATE:20260413\r\nEND:VEVENT\r\nEND:VCALENDAR"
	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/7": true,
	})
	expectCollectionRowLock(mock, "calendars", 7)
	expectCreatedEventStateCleared(mock, 7, "test-uid", "test-uid", false)
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
ON CONFLICT (calendar_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_ical = EXCLUDED.raw_ical,
        etag = EXCLUDED.etag,
        summary = EXCLUDED.summary,
        description = EXCLUDED.description,
        location = EXCLUDED.location,
        dtstart = EXCLUDED.dtstart,
        dtend = EXCLUDED.dtend,
        all_day = EXCLUDED.all_day,
        recurrence_start = EXCLUDED.recurrence_start,
        recurrence_until = EXCLUDED.recurrence_until,
        last_modified = NOW()
RETURNING id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified
`)).
		WithArgs(int64(7), "test-uid", "test-uid", rawICAL, "etag-1", "Planning Day", nil, nil, dtstart, dtend, true, nil, nil).
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}).
			AddRow(int64(1), int64(7), "test-uid", "test-uid", rawICAL, "etag-1", "Planning Day", nil, nil, dtstart, dtend, true, now))
	mock.ExpectCommit()

	created, err := repo.Upsert(context.Background(), Event{
		CalendarID: 7,
		UID:        "test-uid",
		RawICAL:    rawICAL,
		ETag:       "etag-1",
	})
	if err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	if created.ResourceName != "test-uid" || created.Summary == nil || *created.Summary != "Planning Day" || !created.AllDay {
		t.Fatalf("Upsert() = %#v", created)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT COUNT(*) FROM events WHERE calendar_id=$1`)).
		WithArgs(int64(7)).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 ORDER BY last_modified DESC LIMIT $2 OFFSET $3`)).
		WithArgs(int64(7), 1, 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}).
			AddRow(int64(2), int64(7), "other", "other.ics", rawICAL, "etag-2", nil, nil, nil, nil, nil, false, now))

	page, err := repo.ListForCalendarPaginated(context.Background(), 7, 1, 1)
	if err != nil {
		t.Fatalf("ListForCalendarPaginated() error = %v", err)
	}
	if page.TotalCount != 2 || page.Limit != 1 || page.Offset != 1 || len(page.Items) != 1 {
		t.Fatalf("ListForCalendarPaginated() = %#v", page)
	}

	events, err := repo.ListByUIDs(context.Background(), 7, nil)
	if err != nil {
		t.Fatalf("ListByUIDs() error = %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("ListByUIDs() = %#v, want empty", events)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT COALESCE(MAX(last_modified), '1970-01-01T00:00:00Z') FROM events WHERE calendar_id=$1`)).
		WithArgs(int64(7)).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(time.Date(2026, 4, 12, 9, 0, 0, 0, time.FixedZone("CDT", -5*3600))))
	max, err := repo.MaxLastModified(context.Background(), 7)
	if err != nil {
		t.Fatalf("MaxLastModified() error = %v", err)
	}
	if max.Location() != time.UTC || max.Hour() != 14 {
		t.Fatalf("MaxLastModified() = %v", max)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventRepoMoveToCalendarRenameWithinSameCalendarCreatesTombstone(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &eventRepo{pool: dbPool{db: db}}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/5": true,
	})
	expectCollectionRowLock(mock, "calendars", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "event-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("old-name"))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE calendar_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(5), "new-name", "event-1").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET calendar_id=$1, resource_name=$2, last_modified=NOW() WHERE calendar_id=$3 AND uid=$4`)).
		WithArgs(int64(5), "new-name", int64(5), "event-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`)).
		WithArgs(int64(5), "event-1", "old-name").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	if err := repo.MoveToCalendar(context.Background(), 5, 5, "event-1", "new-name"); err != nil {
		t.Fatalf("MoveToCalendar() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventRepoMoveToCalendarOverwriteWithinSameCalendarDeletesDestination(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &eventRepo{pool: dbPool{db: db}}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/5": true,
	})
	expectCollectionRowLock(mock, "calendars", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "event-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("old-name"))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE calendar_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(5), "new-name", "event-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET calendar_id=$1, resource_name=$2, last_modified=NOW() WHERE calendar_id=$3 AND uid=$4`)).
		WithArgs(int64(5), "new-name", int64(5), "event-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`)).
		WithArgs(int64(5), "event-1", "old-name").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	if err := repo.MoveToCalendar(context.Background(), 5, 5, "event-1", "new-name"); err != nil {
		t.Fatalf("MoveToCalendar() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventRepoMoveToCalendarRejectsDestinationUIDRebindAcrossCalendars(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &eventRepo{pool: dbPool{db: db}}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/5": true,
		"/dav/calendars/9": true,
	})
	expectCollectionRowLock(mock, "calendars", 5)
	expectCollectionRowLock(mock, "calendars", 9)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "event-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("source-name"))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(9), "event-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("old-dest-name"))
	mock.ExpectRollback()

	err = repo.MoveToCalendar(context.Background(), 5, 9, "event-1", "new-dest-name")
	if err != ErrConflict {
		t.Fatalf("MoveToCalendar() error = %v, want ErrConflict", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventRepoAndAddressBookRepoReturnNilOrErrNotFound(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	eventRepo := &eventRepo{pool: dbPool{db: db}}
	addressBookRepo := &addressBookRepo{pool: dbPool{db: db}}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(2), "missing").
		WillReturnError(sql.ErrNoRows)
	ev, err := eventRepo.GetByUID(context.Background(), 2, "missing")
	if err != nil {
		t.Fatalf("GetByUID() error = %v", err)
	}
	if ev != nil {
		t.Fatalf("GetByUID() = %#v, want nil", ev)
	}

	expectCollectionDeleteLocks(mock, "address_books", CollectionKindAddressBook, "/dav/addressbooks/12", 12, "Contacts")
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM address_books WHERE id=$1 AND user_id=$2`)).
		WithArgs(int64(12), int64(4)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	if err := addressBookRepo.Delete(context.Background(), 4, 12); err != ErrNotFound {
		t.Fatalf("Delete() error = %v, want ErrNotFound", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventAndAddressBookListQueries(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	eventRepo := &eventRepo{pool: dbPool{db: db}}
	bookRepo := &addressBookRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND uid = ANY($2)`)).
		WithArgs(int64(7), sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}).
			AddRow(int64(1), int64(7), "uid-1", "uid-1.ics", "BEGIN:VCALENDAR", "etag-1", "Meeting", nil, nil, now, now.Add(time.Hour), false, now))
	byUIDs, err := eventRepo.ListByUIDs(context.Background(), 7, []string{"uid-1"})
	if err != nil {
		t.Fatalf("ListByUIDs() error = %v", err)
	}
	if len(byUIDs) != 1 || byUIDs[0].Summary == nil || *byUIDs[0].Summary != "Meeting" {
		t.Fatalf("ListByUIDs() = %#v", byUIDs)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND resource_name=$2`)).
		WithArgs(int64(7), "missing.ics").
		WillReturnError(sql.ErrNoRows)
	resource, err := eventRepo.GetByResourceName(context.Background(), 7, "missing.ics")
	if err != nil {
		t.Fatalf("GetByResourceName() error = %v", err)
	}
	if resource != nil {
		t.Fatalf("GetByResourceName() = %#v, want nil", resource)
	}

	// The unfiltered calendar page is the read idx_events_calendar_keyset
	// exists for, and it is the one statement assembled through a builder
	// rather than written as a literal -- so the assembled text is what has to
	// be pinned. A leading column or an ORDER BY that stopped matching the
	// index would drop the read back onto the primary key while staying
	// correct, which no result assertion can see.
	eventColumnNames := []string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND (calendar_id, id) > ($1, $2) ORDER BY calendar_id ASC, id ASC LIMIT $3`)).
		WithArgs(int64(7), int64(4), 256).
		WillReturnRows(sqlmock.NewRows(eventColumnNames).
			AddRow(int64(5), int64(7), "uid-5", "uid-5.ics", "BEGIN:VCALENDAR", "etag-5", "Paged", nil, nil, nil, nil, true, now))
	page, err := eventRepo.ListForCalendarPageAfter(context.Background(), 7, 4, 256, EventFilter{})
	if err != nil {
		t.Fatalf("ListForCalendarPageAfter() error = %v", err)
	}
	if len(page) != 1 || page[0].ID != 5 {
		t.Fatalf("ListForCalendarPageAfter() = %#v", page)
	}

	// A time-range narrows the same page. The filter is appended between the
	// keyset predicate and the ORDER BY, so this pins that the range does not
	// displace either of them.
	rangeStart := now.Add(-24 * time.Hour)
	rangeEnd := now.Add(24 * time.Hour)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND (calendar_id, id) > ($1, $2) AND COALESCE(recurrence_until, dtend, 'infinity'::timestamptz) >= $3 AND COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz) <= $4 ORDER BY calendar_id ASC, id ASC LIMIT $5`)).
		WithArgs(int64(7), int64(4), rangeStart.UTC(), rangeEnd.UTC(), 256).
		WillReturnRows(sqlmock.NewRows(eventColumnNames).
			AddRow(int64(6), int64(7), "uid-6", "uid-6.ics", "BEGIN:VCALENDAR", "etag-6", "In range", nil, nil, nil, nil, true, now))
	filtered, err := eventRepo.ListForCalendarPageAfter(context.Background(), 7, 4, 256, EventFilter{Start: &rangeStart, End: &rangeEnd})
	if err != nil {
		t.Fatalf("ListForCalendarPageAfter(filtered) error = %v", err)
	}
	if len(filtered) != 1 || filtered[0].ID != 6 {
		t.Fatalf("ListForCalendarPageAfter(filtered) = %#v", filtered)
	}

	emptyPage, err := eventRepo.ListForCalendarPageAfter(context.Background(), 7, 4, 0, EventFilter{})
	if err != nil {
		t.Fatalf("ListForCalendarPageAfter(limit 0) error = %v", err)
	}
	if len(emptyPage) != 0 {
		t.Fatalf("ListForCalendarPageAfter(limit 0) = %#v", emptyPage)
	}

	mock.ExpectQuery(`(?s)SELECT e.id, e.calendar_id, e.uid, e.resource_name, e.raw_ical, e.etag, e.summary, e.description, e.location, e.dtstart, e.dtend, e.all_day, e.last_modified.*FROM calendars c\s+CROSS JOIN LATERAL.*FROM events e.*ORDER BY e.last_modified DESC, e.id DESC\s+LIMIT \$2.*JOIN events ge ON ge.object_acl_path = g.resource_path.*LIMIT \$2.*ORDER BY e.last_modified DESC, e.id DESC`).
		WithArgs(int64(4), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}).
			AddRow(int64(3), int64(8), "uid-3", "uid-3.ics", "BEGIN:VCALENDAR", "etag-3", nil, nil, nil, nil, nil, false, now))
	recent, err := eventRepo.ListRecentByUser(context.Background(), 4, 2)
	if err != nil {
		t.Fatalf("ListRecentByUser() error = %v", err)
	}
	if len(recent) != 1 || recent[0].UID != "uid-3" {
		t.Fatalf("ListRecentByUser() = %#v", recent)
	}

	mock.ExpectQuery(`(?s)SELECT e.id, e.calendar_id, e.uid, e.resource_name, e.raw_ical, e.etag, e.summary, e.description, e.location, e.dtstart, e.dtend, e.all_day, e.last_modified.*a.resource_path = e.object_acl_path.*LIMIT \$2`).
		WithArgs(int64(4), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}).
			AddRow(int64(6), int64(8), "uid-object", "uid-object", "BEGIN:VCALENDAR", "etag-6", "Direct Grant", nil, nil, nil, nil, false, now))
	recent, err = eventRepo.ListRecentByUser(context.Background(), 4, 2)
	if err != nil {
		t.Fatalf("ListRecentByUser() direct grant error = %v", err)
	}
	if len(recent) != 1 || recent[0].UID != "uid-object" {
		t.Fatalf("ListRecentByUser() direct grant = %#v", recent)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, user_id, name, display_name, display_name_lang, description, description_lang, ctag, created_at, updated_at FROM address_books WHERE user_id=$1 ORDER BY created_at`)).
		WithArgs(int64(4)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "display_name", "display_name_lang", "description", "description_lang", "ctag", "created_at", "updated_at"}).
			AddRow(int64(1), int64(4), "Contacts", nil, nil, nil, nil, int64(1), now, now))
	books, err := bookRepo.ListByUser(context.Background(), 4)
	if err != nil {
		t.Fatalf("ListByUser() error = %v", err)
	}
	if len(books) != 1 || books[0].Description != nil {
		t.Fatalf("ListByUser() = %#v", books)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestContactRepoUpsertAndMoveToAddressBook(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &contactRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()
	birthday := time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC)
	rawVCard := "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Jane Doe\r\nEMAIL:jane@example.com\r\nBDAY:1990-05-15\r\nEND:VCARD"

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
ON CONFLICT (address_book_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_vcard = EXCLUDED.raw_vcard,
        etag = EXCLUDED.etag,
        display_name = EXCLUDED.display_name,
        primary_email = EXCLUDED.primary_email,
        birthday = EXCLUDED.birthday,
        last_modified = NOW()
RETURNING id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified
`)).
		WithArgs(int64(5), "contact-1", "contact-1", rawVCard, "etag-1", "Jane Doe", "jane@example.com", birthday).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(1), int64(5), "contact-1", "contact-1", rawVCard, "etag-1", "Jane Doe", "jane@example.com", birthday, now))
	mock.ExpectCommit()

	created, err := repo.Upsert(context.Background(), Contact{
		AddressBookID: 5,
		UID:           "contact-1",
		RawVCard:      rawVCard,
		ETag:          "etag-1",
	})
	if err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	if created.DisplayName == nil || *created.DisplayName != "Jane Doe" || created.PrimaryEmail == nil || *created.PrimaryEmail != "jane@example.com" || created.Birthday == nil {
		t.Fatalf("Upsert() = %#v", created)
	}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
		"/dav/addressbooks/9": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	expectCollectionRowLock(mock, "address_books", 9)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "contact-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("contact-1"))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(9), "contact-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(9), "contact-1-copy", "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(9), "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE address_book_id=$3 AND uid=$4`)).
		WithArgs(int64(9), "contact-1-copy", int64(5), "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`)).
		WithArgs(int64(5), "contact-1", "contact-1").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE address_books SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(5)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	if err := repo.MoveToAddressBook(context.Background(), 5, 9, "contact-1", "contact-1-copy"); err != nil {
		t.Fatalf("MoveToAddressBook() error = %v", err)
	}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
		"/dav/addressbooks/9": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	expectCollectionRowLock(mock, "address_books", 9)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "missing").
		WillReturnError(sql.ErrNoRows)
	mock.ExpectRollback()
	if err := repo.MoveToAddressBook(context.Background(), 5, 9, "missing", "missing-copy"); err != ErrNotFound {
		t.Fatalf("MoveToAddressBook() error = %v, want ErrNotFound", err)
	}

	contacts, err := repo.ListMetadataByUIDs(context.Background(), 5, []string{})
	if err != nil {
		t.Fatalf("ListMetadataByUIDs() error = %v", err)
	}
	if len(contacts) != 0 {
		t.Fatalf("ListMetadataByUIDs() = %#v, want empty", contacts)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestContactRepoMoveToAddressBookRenameWithinSameBookCreatesTombstone(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &contactRepo{pool: dbPool{db: db}}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "contact-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("legacy-name"))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(5), "renamed-contact", "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE address_book_id=$3 AND uid=$4`)).
		WithArgs(int64(5), "renamed-contact", int64(5), "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`)).
		WithArgs(int64(5), "contact-1", "legacy-name").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	if err := repo.MoveToAddressBook(context.Background(), 5, 5, "contact-1", "renamed-contact"); err != nil {
		t.Fatalf("MoveToAddressBook() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestContactRepoMoveToAddressBookOverwriteWithinSameBookDeletesDestination(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &contactRepo{pool: dbPool{db: db}}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "contact-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("old-name"))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(5), "new-name", "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE address_book_id=$3 AND uid=$4`)).
		WithArgs(int64(5), "new-name", int64(5), "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`)).
		WithArgs(int64(5), "contact-1", "old-name").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	if err := repo.MoveToAddressBook(context.Background(), 5, 5, "contact-1", "new-name"); err != nil {
		t.Fatalf("MoveToAddressBook() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestEventRepoUpsertMapsResourceNameConflictsToErrConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &eventRepo{pool: dbPool{db: db}}
	rawICAL := "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:ev-1\r\nSUMMARY:Meeting\r\nEND:VEVENT\r\nEND:VCALENDAR"

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/7": true,
	})
	expectCollectionRowLock(mock, "calendars", 7)
	expectCreatedEventStateCleared(mock, 7, "ev-1", "renamed", true)
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
ON CONFLICT (calendar_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_ical = EXCLUDED.raw_ical,
        etag = EXCLUDED.etag,
        summary = EXCLUDED.summary,
        description = EXCLUDED.description,
        location = EXCLUDED.location,
        dtstart = EXCLUDED.dtstart,
        dtend = EXCLUDED.dtend,
        all_day = EXCLUDED.all_day,
        recurrence_start = EXCLUDED.recurrence_start,
        recurrence_until = EXCLUDED.recurrence_until,
        last_modified = NOW()
RETURNING id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified
`)).
		WillReturnError(&pq.Error{Code: "23505", Constraint: "events_calendar_resource_name_unique"})
	mock.ExpectRollback()

	_, err = repo.Upsert(context.Background(), Event{
		CalendarID:   7,
		UID:          "ev-1",
		ResourceName: "renamed",
		RawICAL:      rawICAL,
		ETag:         "etag-1",
	})
	if err != ErrConflict {
		t.Fatalf("Upsert() error = %v, want ErrConflict", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestContactRepoUpsertMapsResourceNameConflictsToErrConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &contactRepo{pool: dbPool{db: db}}
	rawVCard := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:contact-1\r\nFN:Jane Doe\r\nEND:VCARD\r\n"

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
ON CONFLICT (address_book_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_vcard = EXCLUDED.raw_vcard,
        etag = EXCLUDED.etag,
        display_name = EXCLUDED.display_name,
        primary_email = EXCLUDED.primary_email,
        birthday = EXCLUDED.birthday,
        last_modified = NOW()
RETURNING id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified
`)).
		WithArgs(int64(5), "contact-1", "renamed", rawVCard, "etag-1", "Jane Doe", nil, nil).
		WillReturnError(&pq.Error{Code: "23505", Constraint: "idx_contacts_resource_name"})
	mock.ExpectRollback()

	_, err = repo.Upsert(context.Background(), Contact{
		AddressBookID: 5,
		UID:           "contact-1",
		ResourceName:  "renamed",
		RawVCard:      rawVCard,
		ETag:          "etag-1",
	})
	if err != ErrConflict {
		t.Fatalf("Upsert() error = %v, want ErrConflict", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestContactRepoCopyToAddressBookRenameExistingUIDCreatesDestinationTombstone(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &contactRepo{pool: dbPool{db: db}}
	now := time.Now()
	rawVCard := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:contact-1\r\nFN:Jane Doe\r\nEND:VCARD\r\n"

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
		"/dav/addressbooks/9": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	expectCollectionRowLock(mock, "address_books", 9)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "contact-1").
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(1), int64(5), "contact-1", "source-name", rawVCard, "etag-src", "Jane Doe", nil, nil, now))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(9), "contact-1").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("old-dest-name"))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(9), "new-dest-name", "contact-1").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`)).
		WithArgs(int64(9), "contact-1", "old-dest-name").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
ON CONFLICT (address_book_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_vcard = EXCLUDED.raw_vcard,
        etag = EXCLUDED.etag,
        display_name = EXCLUDED.display_name,
        primary_email = EXCLUDED.primary_email,
        birthday = EXCLUDED.birthday,
        last_modified = NOW()
RETURNING id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified
`)).
		WithArgs(int64(9), "contact-1", "new-dest-name", rawVCard, "etag-new", "Jane Doe", nil, nil).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(2), int64(9), "contact-1", "new-dest-name", rawVCard, "etag-new", "Jane Doe", nil, nil, now))
	mock.ExpectCommit()

	_, err = repo.CopyToAddressBook(context.Background(), 5, 9, "contact-1", "new-dest-name", "etag-new")
	if err != nil {
		t.Fatalf("CopyToAddressBook() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreCreateCalendarAndStateRunsInSingleTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{collectionSegmentLockPath(CollectionKindCalendar, "Work"): true})
	mock.ExpectQuery(regexp.QuoteMeta(createCalendarQuery)).
		WithArgs(int64(4), "Work", nil, nil, nil, nil, nil, nil, nil).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at"}).
			AddRow(int64(12), int64(4), "Work", nil, nil, nil, nil, nil, nil, nil, int64(1), now, now))
	expectDeadPropertyUsage(mock, "/dav/calendars/12", 0, 0)
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang)`)).
		WithArgs("/dav/calendars/12", "urn:example:custom", "note", "keep", "").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/calendars/12").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE locks SET resource_path=$1 WHERE resource_path=$2 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/calendars/12", "/dav/calendars/work").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	created, err := st.CreateCalendarAndState(
		context.Background(),
		Calendar{UserID: 4, Name: "Work"},
		[]DeadPropertyMutation{{NamespaceURI: "urn:example:custom", LocalName: "note", InnerXML: "keep"}},
		nil,
		"/dav/calendars/work",
		func(id int64) string { return "/dav/calendars/" + strconv.FormatInt(id, 10) },
	)
	if err != nil {
		t.Fatalf("CreateCalendarAndState() error = %v", err)
	}
	if created.ID != 12 {
		t.Fatalf("CreateCalendarAndState() id = %d, want 12", created.ID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreCreateCalendarAndStateMapsSlugConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	slug := "work"
	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		collectionSegmentLockPath(CollectionKindCalendar, "Work"): true,
		collectionSegmentLockPath(CollectionKindCalendar, "work"): true,
	})
	// The segment is free among the user's calendars when checked; a calendar
	// committed after the check still loses to the slug's unique index.
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT EXISTS (SELECT 1 FROM calendars WHERE user_id=$1 AND (LOWER(slug)=LOWER($2) OR LOWER(name)=LOWER($2)))`)).
		WithArgs(int64(4), "work").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
	mock.ExpectQuery(regexp.QuoteMeta(createCalendarQuery)).
		WithArgs(int64(4), "Work", nil, &slug, nil, nil, nil, nil, nil).
		WillReturnError(&pq.Error{Code: "23505", Constraint: "calendars_slug_ci_unique"})
	mock.ExpectRollback()

	_, err = st.CreateCalendarAndState(
		context.Background(),
		Calendar{UserID: 4, Name: "Work", Slug: &slug},
		nil,
		nil,
		"/dav/calendars/work",
		func(id int64) string { return "/dav/calendars/" + strconv.FormatInt(id, 10) },
	)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("CreateCalendarAndState() error = %v, want ErrConflict", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreCreateCalendarAndStateRechecksLocksInsideTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	pendingPath := "/dav/calendars/.pending/4/work"
	lookupPaths := []string{pendingPath, "/dav/calendars"}
	preconditions := []LockPrecondition{{
		ResourcePath: pendingPath,
		LookupPaths:  lookupPaths,
	}}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                           false,
		"/dav/calendars":                 false,
		"/dav/calendars/.pending":        false,
		"/dav/calendars/.pending/4":      true,
		"/dav/calendars/.pending/4/work": true,
		collectionSegmentLockPath(CollectionKindCalendar, "Work"): true,
	})
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`)).
		WithArgs(pq.Array(lookupPaths)).
		WillReturnRows(sqlmock.NewRows([]string{"token", "resource_path", "user_id", "depth", "expires_at"}).
			AddRow("opaquelocktoken:concurrent", pendingPath, int64(0), "0", time.Now().Add(time.Hour)))
	mock.ExpectRollback()

	_, err = st.CreateCalendarAndState(
		context.Background(),
		Calendar{UserID: 4, Name: "Work"},
		nil,
		preconditions,
		pendingPath,
		func(id int64) string { return "/dav/calendars/" + strconv.FormatInt(id, 10) },
	)
	if !errors.Is(err, ErrLockConflict) {
		t.Fatalf("CreateCalendarAndState() error = %v, want ErrLockConflict", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestCheckLockPreconditions(t *testing.T) {
	now := time.Now()
	target := "/dav/calendars/.pending/4/work"
	parent := "/dav/calendars"
	precondition := LockPrecondition{
		ResourcePath: target,
		LookupPaths:  []string{target, parent},
		Tokens:       []string{"opaquelocktoken:allowed"},
	}

	tests := []struct {
		name  string
		locks []Lock
		want  error
	}{
		{name: "no locks"},
		{
			name:  "matching target token",
			locks: []Lock{{Token: "opaquelocktoken:allowed", ResourcePath: target, Depth: "0", ExpiresAt: now.Add(time.Hour)}},
		},
		{
			name:  "missing target token",
			locks: []Lock{{Token: "opaquelocktoken:other", ResourcePath: target, Depth: "0", ExpiresAt: now.Add(time.Hour)}},
			want:  ErrLockConflict,
		},
		{
			name:  "depth zero ancestor does not apply",
			locks: []Lock{{Token: "opaquelocktoken:other", ResourcePath: parent, Depth: "0", ExpiresAt: now.Add(time.Hour)}},
		},
		{
			name:  "depth infinity ancestor applies",
			locks: []Lock{{Token: "opaquelocktoken:other", ResourcePath: parent, Depth: "infinity", ExpiresAt: now.Add(time.Hour)}},
			want:  ErrLockConflict,
		},
		{
			// The reader (PostgreSQL) returned the lock as active; this
			// process's clock running two seconds ahead of the database's puts
			// a one-second lock's expiry in the past here, and it still binds.
			name:  "lock read as active behind a skewed clock applies",
			locks: []Lock{{Token: "opaquelocktoken:other", ResourcePath: target, Depth: "0", ExpiresAt: now.Add(-time.Second)}},
			want:  ErrLockConflict,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := CheckLockPreconditions([]LockPrecondition{precondition}, test.locks); !errors.Is(err, test.want) {
				t.Fatalf("CheckLockPreconditions() = %v, want %v", err, test.want)
			}
		})
	}
}

// A token an If header held through must still name an active lock whose
// scope includes the resource it was matched against when the write commits:
// one on the resource itself at any depth, or one at depth infinity on an
// ancestor. A token naming none fails the write
// with ErrLockTokenWithdrawn, before any conflict with the locks that remain
// is decided. The requirement only reads: another principal's lock on the
// resource it names refuses nothing, even beside a write that is refused.
func TestCheckLockPreconditionsRequiresHeldTokensToNameApplicableLocks(t *testing.T) {
	const held = "opaquelocktoken:held"
	target := "/dav/calendars/5/event"
	collection := "/dav/calendars/5"
	active := time.Now().Add(time.Hour)
	requirement := NewLockTokenRequirement(target, []string{held})
	foreign := Lock{Token: "opaquelocktoken:other", ResourcePath: target, Depth: "0", ExpiresAt: active}

	tests := []struct {
		name  string
		locks []Lock
		want  error
	}{
		{name: "on the target at depth 0", locks: []Lock{{Token: held, ResourcePath: target, Depth: "0", ExpiresAt: active}}},
		{name: "on the target at depth infinity", locks: []Lock{{Token: held, ResourcePath: target, Depth: "infinity", ExpiresAt: active}}},
		{name: "on the collection at depth infinity", locks: []Lock{{Token: held, ResourcePath: collection, Depth: "infinity", ExpiresAt: active}}},
		{name: "beside another principal's lock", locks: []Lock{{Token: held, ResourcePath: target, Depth: "0", ExpiresAt: active}, foreign}},
		{name: "on the collection at depth 0", locks: []Lock{{Token: held, ResourcePath: collection, Depth: "0", ExpiresAt: active}}, want: ErrLockTokenWithdrawn},
		{name: "on a sibling", locks: []Lock{{Token: held, ResourcePath: collection + "/other", Depth: "infinity", ExpiresAt: active}}, want: ErrLockTokenWithdrawn},
		{name: "read as active behind a skewed clock", locks: []Lock{{Token: held, ResourcePath: target, Depth: "0", ExpiresAt: time.Now().Add(-time.Second)}}},
		{name: "unlocked", want: ErrLockTokenWithdrawn},
		{name: "replaced by another lock", locks: []Lock{foreign}, want: ErrLockTokenWithdrawn},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := CheckLockPreconditions([]LockPrecondition{requirement}, test.locks)
			if !errors.Is(err, test.want) {
				t.Fatalf("CheckLockPreconditions() = %v, want %v", err, test.want)
			}
		})
	}
	if !errors.Is(ErrLockTokenWithdrawn, ErrResourceStateChanged) {
		t.Fatal("ErrLockTokenWithdrawn is not a resource state change")
	}

	write := NewLockPrecondition(collection + "/written")
	withdrawn := []Lock{foreign, {Token: "opaquelocktoken:blocking", ResourcePath: write.ResourcePath, Depth: "0", ExpiresAt: active}}
	if err := CheckLockPreconditions([]LockPrecondition{write, requirement}, withdrawn); !errors.Is(err, ErrLockTokenWithdrawn) {
		t.Fatalf("CheckLockPreconditions() with a withdrawn token beside a refused write = %v, want ErrLockTokenWithdrawn", err)
	}
}

// A token an If header list ruled out with Not must still name no active lock
// whose scope includes the resource the list was matched against when the
// write commits: a lock moved onto the resource, or onto a collection
// containing it at depth infinity, makes the list false and fails the write
// with ErrLockTokenWithdrawn.
func TestCheckLockPreconditionsRequiresRuledOutTokensToNameNoApplicableLock(t *testing.T) {
	const ruledOut = "opaquelocktoken:ruled-out"
	target := "/dav/calendars/5/event"
	collection := "/dav/calendars/5"
	active := time.Now().Add(time.Hour)
	requirement := NewLockTokenRequirement(target, nil)
	requirement.ForbiddenTokens = []string{ruledOut}
	for _, test := range []struct {
		name  string
		locks []Lock
		want  error
	}{
		{name: "unlocked"},
		{name: "on a sibling", locks: []Lock{{Token: ruledOut, ResourcePath: collection + "/other", Depth: "infinity", ExpiresAt: active}}},
		{name: "on the collection at depth 0", locks: []Lock{{Token: ruledOut, ResourcePath: collection, Depth: "0", ExpiresAt: active}}},
		{name: "on the target, read as active behind a skewed clock", locks: []Lock{{Token: ruledOut, ResourcePath: target, Depth: "0", ExpiresAt: time.Now().Add(-time.Second)}}, want: ErrLockTokenWithdrawn},
		{name: "on the target", locks: []Lock{{Token: ruledOut, ResourcePath: target, Depth: "0", ExpiresAt: active}}, want: ErrLockTokenWithdrawn},
		{name: "on the collection at depth infinity", locks: []Lock{{Token: ruledOut, ResourcePath: collection, Depth: "infinity", ExpiresAt: active}}, want: ErrLockTokenWithdrawn},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := CheckLockPreconditions([]LockPrecondition{requirement}, test.locks); !errors.Is(err, test.want) {
				t.Fatalf("CheckLockPreconditions() = %v, want %v", err, test.want)
			}
		})
	}
}

// Where a list was matched against a resource whose other principals' locks
// are concealed from the requester, only their own locks could have matched a
// token it ruled out: their own lock moved onto the resource fails the write,
// another principal's does not, so the write discloses nothing of it.
func TestCheckLockPreconditionsRuledOutTokensOfOneOwner(t *testing.T) {
	const ruledOut = "opaquelocktoken:ruled-out"
	const requester int64 = 3
	target := "/dav/calendars/5/event"
	active := time.Now().Add(time.Hour)
	requirement := NewLockTokenRequirement(target, nil)
	requirement.ForbiddenTokens = []string{ruledOut}
	requirement.ForbiddenOwner = requester
	for _, test := range []struct {
		name  string
		owner int64
		want  error
	}{
		{name: "the requester's own lock", owner: requester, want: ErrLockTokenWithdrawn},
		{name: "another principal's lock", owner: requester + 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			locks := []Lock{{Token: ruledOut, ResourcePath: target, UserID: test.owner, Depth: "0", ExpiresAt: active}}
			if err := CheckLockPreconditions([]LockPrecondition{requirement}, locks); !errors.Is(err, test.want) {
				t.Fatalf("CheckLockPreconditions() = %v, want %v", err, test.want)
			}
		})
	}
}

// A batch of writes, each with its own preconditions and its own copy of the
// same submitted tokens, is checked against one index of the locks read for
// it: the shared depth-infinity locks on their collection are weighed once for
// the whole batch, not once per write.
func TestLockIndexWeighsAncestorLocksOnceAcrossWrites(t *testing.T) {
	const collection = "/dav/addressbooks/5"
	active := time.Now().Add(time.Hour)
	examined := func(n int) int {
		locks := make([]Lock, 0, n)
		for i := range n {
			locks = append(locks, Lock{Token: fmt.Sprintf("opaquelocktoken:shared-%d", i), ResourcePath: collection, LockScope: "shared", Depth: "infinity", ExpiresAt: active})
		}
		index := newLockIndex(locks)
		for i := range n {
			write := NewLockPrecondition(fmt.Sprintf("%s/card-%d", collection, i))
			write.Tokens = []string{locks[n-1].Token}
			if err := index.check([]LockPrecondition{write}); err != nil {
				t.Fatalf("check of card %d under %d shared locks = %v, want the submitted token to admit it", i, n, err)
			}
		}
		return index.examined
	}
	small, large := examined(200), examined(800)
	if large > 5*small {
		t.Fatalf("examined %d locks for 200 cards under 200 shared locks and %d for 800 under 800; want linear growth", small, large)
	}
}

// A collection write checks every member's locks, and a collection can carry
// many shared depth-infinity locks that bind every member alike. Each
// ancestor's locks are weighed once against the request's tokens, not once
// per member: the locks the check examines grow with the members and the
// locks together, not with their product.
func TestCheckLockPreconditionsExaminesEachAncestorsLocksOnce(t *testing.T) {
	const collection = "/dav/calendars/5"
	active := time.Now().Add(time.Hour)
	examined := func(n int) int {
		locks := make([]Lock, 0, n)
		for i := range n {
			locks = append(locks, Lock{Token: fmt.Sprintf("opaquelocktoken:shared-%d", i), ResourcePath: collection, LockScope: "shared", Depth: "infinity", ExpiresAt: active})
		}
		submitted := []string{locks[n-1].Token}
		preconditions := make([]LockPrecondition, 0, n)
		for i := range n {
			precondition := NewLockPrecondition(fmt.Sprintf("%s/member-%d", collection, i))
			precondition.Tokens = submitted
			preconditions = append(preconditions, precondition)
		}
		index := newLockIndex(locks)
		if err := index.check(preconditions); err != nil {
			t.Fatalf("check of %d members under %d shared locks = %v, want the submitted token to admit them", n, n, err)
		}
		return index.examined
	}
	small, large := examined(200), examined(800)
	if large > 5*small {
		t.Fatalf("examined %d locks for 200 members under 200 shared locks and %d for 800 under 800; want linear growth", small, large)
	}
}

// A MKCALENDAR that fails after its dead properties are written must not leave
// them behind: dav_dead_properties is keyed by path with no foreign key to the
// calendar, so only the transaction can retract them.
func TestStoreCreateCalendarAndStateRollsBackDeadPropertiesWhenLockRebindFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{collectionSegmentLockPath(CollectionKindCalendar, "Work"): true})
	mock.ExpectQuery(regexp.QuoteMeta(createCalendarQuery)).
		WithArgs(int64(4), "Work", nil, nil, nil, nil, nil, nil, nil).
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "name_lang", "slug", "description", "description_lang", "timezone", "color", "supported_components", "ctag", "created_at", "updated_at"}).
			AddRow(int64(12), int64(4), "Work", nil, nil, nil, nil, nil, nil, nil, int64(1), now, now))
	expectDeadPropertyUsage(mock, "/dav/calendars/12", 0, 0)
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang)`)).
		WithArgs("/dav/calendars/12", "urn:example:custom", "note", "keep", "").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/calendars/12").
		WillReturnError(errors.New("lock rebind failed"))
	mock.ExpectRollback()

	_, err = st.CreateCalendarAndState(
		context.Background(),
		Calendar{UserID: 4, Name: "Work"},
		[]DeadPropertyMutation{{NamespaceURI: "urn:example:custom", LocalName: "note", InnerXML: "keep"}},
		nil,
		"/dav/calendars/work",
		func(id int64) string { return "/dav/calendars/" + strconv.FormatInt(id, 10) },
	)
	if err == nil {
		t.Fatal("CreateCalendarAndState() error = nil, want error")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreDeleteEventAndStateRunsInSingleTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	eventColumns := []string{"id", "calendar_id", "uid", "resource_name", "raw_ical", "etag", "summary", "description", "location", "dtstart", "dtend", "all_day", "last_modified"}

	mock.ExpectBegin()
	expectMemberACLRead(mock, "/dav/calendars/7/renamed")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/7": true,
	})
	expectMemberACLRead(mock, "/dav/calendars/7/renamed")
	expectDAVObjectIdentityLocks(mock, "calendar-object", 7, "renamed", "event-1")
	expectCollectionRowLock(mock, "calendars", 7)
	mock.ExpectQuery(`SELECT .* FROM events WHERE calendar_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(7), "renamed").
		WillReturnRows(sqlmock.NewRows(eventColumns).AddRow(int64(10), int64(7), "event-1", "renamed", "raw", "etag", nil, nil, nil, nil, nil, false, now))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE id=$1`)).
		WithArgs(int64(10)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1`)).
		WithArgs("/dav/calendars/7/renamed").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path=$1`)).
		WithArgs("/dav/calendars/7/renamed").
		WillReturnError(errors.New("acl delete failed"))
	mock.ExpectRollback()

	err = st.DeleteEventAndState(context.Background(), 7, DAVResourceState{Exists: true, UID: "event-1", ResourceName: "renamed", ETag: "etag", RawData: "raw"}, "/dav/calendars/7/renamed", nil)
	if err == nil {
		t.Fatal("DeleteEventAndState() error = nil, want error")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreDeleteEventAndStateRechecksLocksInsideTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	resourcePath := "/dav/calendars/7/event"
	lookupPaths := []string{resourcePath, "/dav/calendars/7"}
	preconditions := []LockPrecondition{{ResourcePath: resourcePath, LookupPaths: lookupPaths}}

	mock.ExpectBegin()
	expectMemberACLRead(mock, resourcePath)
	// The member's own path lock is left out: the delete holds its calendar
	// exclusively, which every write to the member also takes.
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/7": true,
	})
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`)).
		WithArgs(pq.Array(lookupPaths)).
		WillReturnRows(sqlmock.NewRows([]string{"token", "resource_path", "user_id", "depth", "expires_at"}).
			AddRow("opaquelocktoken:concurrent", resourcePath, int64(0), "0", time.Now().Add(time.Hour)))
	mock.ExpectRollback()

	err = st.DeleteEventAndState(context.Background(), 7, DAVResourceState{Exists: true, UID: "event", ResourceName: "event"}, resourcePath, preconditions)
	if !errors.Is(err, ErrLockConflict) {
		t.Fatalf("DeleteEventAndState() error = %v, want ErrLockConflict", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreDeleteContactAndStateRunsInSingleTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	expectDAVObjectIdentityLocks(mock, "contact-object", 5, "contact.v1", "contact-1")
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(5), "contact.v1").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(5), "contact-1", "contact.v1", "raw", "etag", nil, nil, nil, now))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE id=$1`)).
		WithArgs(int64(10)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1`)).
		WithArgs("/dav/addressbooks/5/contact.v1").
		WillReturnError(errors.New("lock delete failed"))
	mock.ExpectRollback()

	err = st.DeleteContactAndState(context.Background(), 5, DAVResourceState{Exists: true, UID: "contact-1", ResourceName: "contact.v1", ETag: "etag", RawData: "raw"}, "/dav/addressbooks/5/contact.v1", nil)
	if err == nil {
		t.Fatal("DeleteContactAndState() error = nil, want error")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// A delete removes the state at the contact's own state path and no other:
// contact-1.vcf is another member's.
func TestStoreDeleteContactAndStateDeletesACLState(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	expectDAVObjectIdentityLocks(mock, "contact-object", 5, "contact-1", "contact-1")
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(5), "contact-1").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(5), "contact-1", "contact-1", "raw", "etag", nil, nil, nil, now))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE id=$1`)).
		WithArgs(int64(10)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1`)).
		WithArgs("/dav/addressbooks/5/contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path=$1`)).
		WithArgs("/dav/addressbooks/5/contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM dav_dead_properties WHERE resource_path=$1`)).
		WithArgs("/dav/addressbooks/5/contact-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	if err := st.DeleteContactAndState(context.Background(), 5, DAVResourceState{Exists: true, UID: "contact-1", ResourceName: "contact-1", ETag: "etag", RawData: "raw"}, "/dav/addressbooks/5/contact-1", nil); err != nil {
		t.Fatalf("DeleteContactAndState() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// A contact PUT takes its address book's path locks and then the contact's
// identity locks in one statement, so the collection's critical section does
// not spend a round trip on each. Splitting them or taking the identity locks
// first fails here.
func TestStorePutContactObjectTakesPathAndIdentityLocksInOneStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}
	const raw = "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:contact-1\r\nFN:Contact\r\nEND:VCARD\r\n"

	mock.ExpectBegin()
	expectDAVPathAndIdentityLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	}, "contact-object:5:name:contact.v1", "contact-object:5:uid:contact-1")
	expectCollectionRowLock(mock, "address_books", 5)
	mock.ExpectQuery(regexp.QuoteMeta(`FROM contacts
WHERE address_book_id=$1 AND (resource_name = ANY($2::text[]) OR uid = ANY($3::text[]))
FOR UPDATE`)).
		WithArgs(int64(5), pq.Array([]string{"contact.v1"}), pq.Array([]string{"contact-1"}), pq.Array([]string(nil))).
		WillReturnRows(sqlmock.NewRows(contactColumns))
	mock.ExpectQuery(`INSERT INTO contacts`).
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(5), "contact-1", "contact.v1", raw, "etag", "Contact", nil, nil, now))
	mock.ExpectCommit()

	result, err := st.PutContactObject(context.Background(), ContactObjectWrite{
		AddressBookID: 5,
		UID:           "contact-1",
		ResourceName:  "contact.v1",
		RawVCard:      raw,
		ETag:          "etag",
		StatePath:     "/dav/addressbooks/5/contact.v1",
	})
	if err != nil {
		t.Fatalf("PutContactObject() error = %v", err)
	}
	if !result.Created {
		t.Fatal("PutContactObject() did not report the contact created")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestLockRepoCreateSerializesAncestorAndDescendantPaths(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &lockRepo{pool: dbPool{db: db}}
	expiresAt := time.Now().Add(time.Hour)

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT lock_scope FROM locks WHERE resource_path = $1 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/addressbooks/5").
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT lock_scope FROM locks WHERE resource_path = ANY($1) AND depth = 'infinity' AND expires_at > clock_timestamp()`)).
		WithArgs(sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	mock.ExpectQuery(regexp.QuoteMeta(lockDescendantScopeQuery)).
		WithArgs(`/dav/addressbooks/5/`, `/dav/addressbooks/50`).
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	expectLockCountBelowUserLimit(mock, 1)
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO locks (token, resource_path, user_id, lock_scope, lock_type, depth, owner_info, timeout_seconds, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, COALESCE($9::timestamptz, clock_timestamp() + $8::integer * interval '1 second'))
RETURNING id, token, resource_path, user_id, lock_scope, lock_type, depth, timeout_seconds, created_at, expires_at, owner_info
`)).
		WithArgs("opaquelocktoken:test", "/dav/addressbooks/5", int64(1), "exclusive", "write", "infinity", "", 3600, expiresAt).
		WillReturnRows(sqlmock.NewRows([]string{"id", "token", "resource_path", "user_id", "lock_scope", "lock_type", "depth", "timeout_seconds", "created_at", "expires_at", "owner_info"}).
			AddRow(int64(1), "opaquelocktoken:test", "/dav/addressbooks/5", int64(1), "exclusive", "write", "infinity", 3600, time.Now(), expiresAt, ""))
	mock.ExpectCommit()

	_, err = repo.Create(context.Background(), Lock{
		Token:          "opaquelocktoken:test",
		ResourcePath:   "/dav/addressbooks/5",
		UserID:         1,
		LockScope:      "exclusive",
		LockType:       "write",
		Depth:          "infinity",
		TimeoutSeconds: 3600,
		ExpiresAt:      expiresAt,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestLockRepoCreateCanonicalizesPendingCalendarAfterSerialization(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &lockRepo{pool: dbPool{db: db}}
	expiresAt := time.Now().Add(time.Hour)
	pendingPath := "/dav/calendars/.pending/4/work"
	canonicalPath := "/dav/calendars/12"

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                           false,
		"/dav/calendars":                 false,
		"/dav/calendars/.pending":        false,
		"/dav/calendars/.pending/4":      true,
		"/dav/calendars/.pending/4/work": true,
	})
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id FROM calendars WHERE user_id=$1 AND LOWER(slug)=LOWER($2)`)).
		WithArgs(int64(4), "work").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(12)))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT lock_scope FROM locks WHERE resource_path = $1 AND expires_at > clock_timestamp()`)).
		WithArgs(canonicalPath).
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT lock_scope FROM locks WHERE resource_path = ANY($1) AND depth = 'infinity' AND expires_at > clock_timestamp()`)).
		WithArgs(pq.Array([]string{"/dav/calendars", "/dav"})).
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	expectLockCountBelowUserLimit(mock, 4)
	mock.ExpectQuery(regexp.QuoteMeta(`
INSERT INTO locks (token, resource_path, user_id, lock_scope, lock_type, depth, owner_info, timeout_seconds, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, COALESCE($9::timestamptz, clock_timestamp() + $8::integer * interval '1 second'))
RETURNING id, token, resource_path, user_id, lock_scope, lock_type, depth, timeout_seconds, created_at, expires_at, owner_info
`)).
		WithArgs("opaquelocktoken:late", canonicalPath, int64(4), "exclusive", "write", "0", "", 3600, expiresAt).
		WillReturnRows(sqlmock.NewRows([]string{"id", "token", "resource_path", "user_id", "lock_scope", "lock_type", "depth", "timeout_seconds", "created_at", "expires_at", "owner_info"}).
			AddRow(int64(9), "opaquelocktoken:late", canonicalPath, int64(4), "exclusive", "write", "0", 3600, time.Now(), expiresAt, ""))
	mock.ExpectCommit()

	created, err := repo.Create(context.Background(), Lock{
		Token:          "opaquelocktoken:late",
		ResourcePath:   pendingPath,
		UserID:         4,
		LockScope:      "exclusive",
		LockType:       "write",
		Depth:          "0",
		TimeoutSeconds: 3600,
		ExpiresAt:      expiresAt,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created.ResourcePath != canonicalPath {
		t.Fatalf("Create() resource path = %q, want %q", created.ResourcePath, canonicalPath)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestLockRepoMoveResourcePath(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &lockRepo{pool: dbPool{db: db}}

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/addressbooks/5").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE locks SET resource_path=$1 WHERE resource_path=$2 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/addressbooks/5", "/dav/addressbooks/.pending/1/NewBook").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	if err := repo.MoveResourcePath(context.Background(), "/dav/addressbooks/.pending/1/NewBook", "/dav/addressbooks/5"); err != nil {
		t.Fatalf("MoveResourcePath() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// UNLOCK deletes a lock under the DAV path locks of the resource it is on,
// taken as creating it took them: a write that checked the lock in its own
// transaction holds one of them until it commits, so the lock cannot vanish
// between that check and the commit. A depth-infinity lock on a collection
// takes the collection exclusively, which conflicts with every write below it
// whichever mode that write holds it in. A lock moved to another resource
// before its path was locked is deleted under that resource's path locks.
func TestLockRepoDeleteTakesTheLockedResourcesPathLocksFirst(t *testing.T) {
	const token = "opaquelocktoken:test"
	selectPath := regexp.QuoteMeta(`SELECT resource_path FROM locks WHERE token=$1`)
	deleteLock := regexp.QuoteMeta(`DELETE FROM locks WHERE token=$1 AND resource_path=$2`)
	expectLockAt := func(mock sqlmock.Sqlmock, resourcePath string) {
		mock.ExpectQuery(selectPath).WithArgs(token).
			WillReturnRows(sqlmock.NewRows([]string{"resource_path"}).AddRow(resourcePath))
	}

	tests := []struct {
		name   string
		expect func(sqlmock.Sqlmock)
	}{
		{
			name: "collection lock",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5")
				expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true})
				mock.ExpectExec(deleteLock).WithArgs(token, "/dav/calendars/5").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			},
		},
		{
			name: "moved before its path was locked",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5/old")
				expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, "/dav/calendars/5/old": true})
				mock.ExpectExec(deleteLock).WithArgs(token, "/dav/calendars/5/old").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectRollback()
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5/new")
				expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, "/dav/calendars/5/new": true})
				mock.ExpectExec(deleteLock).WithArgs(token, "/dav/calendars/5/new").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			},
		},
		{
			name: "already gone",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery(selectPath).WithArgs(token).WillReturnRows(sqlmock.NewRows([]string{"resource_path"}))
				mock.ExpectRollback()
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New() error = %v", err)
			}
			defer db.Close()
			test.expect(mock)

			if err := (&lockRepo{pool: dbPool{db: db}}).Delete(context.Background(), token); err != nil {
				t.Fatalf("Delete() error = %v", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("sql expectations: %v", err)
			}
		})
	}
}

// An UNLOCK whose If header held through a lock token deletes the lock only
// while that token still names a lock on the resource the header matched it
// against, checked under the path locks the deletion takes in one pass: the
// unlocked lock's own exclusively, the other resource's shared. A token gone
// fails the UNLOCK with ErrLockTokenWithdrawn and deletes nothing.
func TestStoreDeleteLockAndStateRequiresTheLockTokensItsIfHeaderHeldThrough(t *testing.T) {
	const token, held = "opaquelocktoken:unlocked", "opaquelocktoken:held"
	requirement := NewLockTokenRequirement("/dav/addressbooks/6/card", []string{held})
	lockColumns := []string{"token", "resource_path", "user_id", "depth", "expires_at"}
	for _, tc := range []struct {
		name  string
		locks *sqlmock.Rows
		want  error
	}{
		{name: "held", locks: sqlmock.NewRows(lockColumns).AddRow(held, "/dav/addressbooks/6/card", int64(0), "0", time.Now().Add(time.Hour))},
		{name: "withdrawn", locks: sqlmock.NewRows(lockColumns), want: ErrLockTokenWithdrawn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New() error = %v", err)
			}
			defer db.Close()
			mock.ExpectBegin()
			mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_path FROM locks WHERE token=$1 AND expires_at > clock_timestamp()`)).WithArgs(token).
				WillReturnRows(sqlmock.NewRows([]string{"resource_path"}).AddRow("/dav/calendars/5"))
			expectDAVPathLocks(mock, map[string]bool{
				"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true,
				"/dav/addressbooks": false, "/dav/addressbooks/6": false, "/dav/addressbooks/6/card": false,
			})
			mock.ExpectQuery(regexp.QuoteMeta(`SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`)).
				WithArgs(pq.Array(requirement.LookupPaths)).
				WillReturnRows(tc.locks)
			if tc.want == nil {
				mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE token=$1 AND resource_path=$2 AND expires_at > clock_timestamp()`)).WithArgs(token, "/dav/calendars/5").
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}

			if err := New(db).DeleteLockAndState(context.Background(), token, "/dav/calendars/5", []LockPrecondition{requirement}); !errors.Is(err, tc.want) {
				t.Fatalf("DeleteLockAndState() error = %v, want %v", err, tc.want)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("sql expectations: %v", err)
			}
		})
	}
}

// A LOCK refresh whose If header held through a lock token updates the lock
// only while that token still names a lock on the resource the header matched
// it against, checked under the path locks the refresh takes in one pass: the
// refreshed lock's own exclusively, the other resource's shared. A token gone
// fails the refresh with ErrLockTokenWithdrawn and changes no expiry. A lock
// moved before its path was locked is refreshed under its new path's locks.
func TestLockRefreshTakesThePathLocksAndRequiresTheLockTokensItsIfHeaderHeldThrough(t *testing.T) {
	const token, held = "opaquelocktoken:refreshed", "opaquelocktoken:held"
	requirement := NewLockTokenRequirement("/dav/addressbooks/6/card", []string{held})
	expiry := time.Now().Add(2 * time.Hour)
	selectPath := regexp.QuoteMeta(`SELECT resource_path FROM locks WHERE token=$1 AND expires_at > clock_timestamp()`)
	update := regexp.QuoteMeta(`UPDATE locks SET timeout_seconds=$1, expires_at=COALESCE($2::timestamptz, clock_timestamp() + $1::integer * interval '1 second') WHERE token=$3 AND resource_path=$4 AND expires_at > clock_timestamp() RETURNING ` + lockColumnsWithOwner)
	lockRead := regexp.QuoteMeta(`SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`)
	lockColumnsRead := []string{"token", "resource_path", "user_id", "depth", "expires_at"}
	expectLockAt := func(mock sqlmock.Sqlmock, resourcePath string) {
		mock.ExpectQuery(selectPath).WithArgs(token).WillReturnRows(sqlmock.NewRows([]string{"resource_path"}).AddRow(resourcePath))
	}
	refreshedRow := func(resourcePath string) *sqlmock.Rows {
		return sqlmock.NewRows([]string{"id", "token", "resource_path", "user_id", "lock_scope", "lock_type", "depth", "timeout_seconds", "created_at", "expires_at", "owner_info"}).
			AddRow(int64(1), token, resourcePath, int64(1), "shared", "write", "0", 7200, time.Now(), expiry, "")
	}
	withRequirement := map[string]bool{
		"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, "/dav/calendars/5/event": true,
		"/dav/addressbooks": false, "/dav/addressbooks/6": false, "/dav/addressbooks/6/card": false,
	}

	tests := []struct {
		name    string
		expect  func(sqlmock.Sqlmock)
		refresh func(*sql.DB) (*Lock, error)
		want    error
	}{
		{
			name: "held",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5/event")
				expectDAVPathLocks(mock, withRequirement)
				mock.ExpectQuery(lockRead).WithArgs(pq.Array(requirement.LookupPaths)).
					WillReturnRows(sqlmock.NewRows(lockColumnsRead).AddRow(held, "/dav/addressbooks/6", int64(0), "infinity", expiry))
				mock.ExpectQuery(update).WithArgs(7200, nil, token, "/dav/calendars/5/event").WillReturnRows(refreshedRow("/dav/calendars/5/event"))
				mock.ExpectCommit()
			},
			refresh: func(db *sql.DB) (*Lock, error) {
				return New(db).RefreshLockAndState(context.Background(), token, "/dav/calendars/5/event", 7200, []LockPrecondition{requirement})
			},
		},
		{
			name: "withdrawn",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5/event")
				expectDAVPathLocks(mock, withRequirement)
				mock.ExpectQuery(lockRead).WithArgs(pq.Array(requirement.LookupPaths)).WillReturnRows(sqlmock.NewRows(lockColumnsRead))
				mock.ExpectRollback()
			},
			refresh: func(db *sql.DB) (*Lock, error) {
				return New(db).RefreshLockAndState(context.Background(), token, "/dav/calendars/5/event", 7200, []LockPrecondition{requirement})
			},
			want: ErrLockTokenWithdrawn,
		},
		{
			name: "moved before its path was locked",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5/old")
				expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, "/dav/calendars/5/old": true})
				mock.ExpectQuery(update).WithArgs(7200, expiry, token, "/dav/calendars/5/old").WillReturnRows(sqlmock.NewRows([]string{"id"}))
				mock.ExpectRollback()
				mock.ExpectBegin()
				expectLockAt(mock, "/dav/calendars/5/new")
				expectDAVPathLocks(mock, map[string]bool{"/dav": false, "/dav/calendars": false, "/dav/calendars/5": true, "/dav/calendars/5/new": true})
				mock.ExpectQuery(update).WithArgs(7200, expiry, token, "/dav/calendars/5/new").WillReturnRows(refreshedRow("/dav/calendars/5/new"))
				mock.ExpectCommit()
			},
			refresh: func(db *sql.DB) (*Lock, error) {
				return (&lockRepo{pool: dbPool{db: db}}).Refresh(context.Background(), token, 7200, expiry)
			},
		},
		{
			name: "gone",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery(selectPath).WithArgs(token).WillReturnRows(sqlmock.NewRows([]string{"resource_path"}))
				mock.ExpectRollback()
			},
			refresh: func(db *sql.DB) (*Lock, error) {
				return (&lockRepo{pool: dbPool{db: db}}).Refresh(context.Background(), token, 7200, expiry)
			},
			want: ErrNotFound,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New() error = %v", err)
			}
			defer db.Close()
			test.expect(mock)

			refreshed, err := test.refresh(db)
			if !errors.Is(err, test.want) {
				t.Fatalf("refresh error = %v, want %v", err, test.want)
			}
			if test.want == nil && (refreshed == nil || !refreshed.ExpiresAt.Equal(expiry)) {
				t.Fatalf("refreshed lock = %#v, want it to expire at %v", refreshed, expiry)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("sql expectations: %v", err)
			}
		})
	}
}

// MKCOL creates an address book in the transaction that rechecks its lock
// preconditions, the lock tokens its If header held through included, and
// that moves the locks on its pending path to the new book: a withdrawn token
// creates nothing, a held one creates the book with its locks.
func TestStoreCreateAddressBookAndStateRechecksLocksAndRebindsThem(t *testing.T) {
	const token = "opaquelocktoken:pending"
	pendingPath := "/dav/addressbooks/.pending/1/NewBook"
	write := NewLockPrecondition(pendingPath)
	write.Tokens = []string{token}
	preconditions := []LockPrecondition{write, NewLockTokenRequirement(pendingPath, []string{token})}
	lockColumns := []string{"token", "resource_path", "user_id", "depth", "expires_at"}
	for _, tc := range []struct {
		name  string
		locks *sqlmock.Rows
		want  error
	}{
		{name: "held", locks: sqlmock.NewRows(lockColumns).AddRow(token, pendingPath, int64(0), "0", time.Now().Add(time.Hour))},
		{name: "withdrawn", locks: sqlmock.NewRows(lockColumns), want: ErrLockTokenWithdrawn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New() error = %v", err)
			}
			defer db.Close()
			mock.ExpectBegin()
			expectDAVPathLocks(mock, map[string]bool{
				"/dav": false, "/dav/addressbooks": false, "/dav/addressbooks/.pending": false,
				"/dav/addressbooks/.pending/1": true, pendingPath: true,
			})
			mock.ExpectQuery(regexp.QuoteMeta(`SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`)).
				WithArgs(pq.Array(write.LookupPaths)).
				WillReturnRows(tc.locks)
			if tc.want == nil {
				now := time.Now()
				mock.ExpectQuery(regexp.QuoteMeta(`SELECT EXISTS (SELECT 1 FROM address_books WHERE user_id=$1 AND name=$2)`)).WithArgs(int64(1), "NewBook").
					WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
				mock.ExpectQuery(regexp.QuoteMeta(createAddressBookQuery)).WithArgs(int64(1), "NewBook", nil, nil, nil, nil).
					WillReturnRows(sqlmock.NewRows([]string{"id", "user_id", "name", "display_name", "display_name_lang", "description", "description_lang", "ctag", "created_at", "updated_at"}).
						AddRow(int64(9), int64(1), "NewBook", nil, nil, nil, nil, int64(1), now, now))
				mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1 AND expires_at > clock_timestamp()`)).WithArgs("/dav/addressbooks/9").
					WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(regexp.QuoteMeta(`UPDATE locks SET resource_path=$1 WHERE resource_path=$2 AND expires_at > clock_timestamp()`)).WithArgs("/dav/addressbooks/9", pendingPath).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}

			created, err := New(db).CreateAddressBookAndState(context.Background(), AddressBook{UserID: 1, Name: "NewBook"}, preconditions)
			if !errors.Is(err, tc.want) {
				t.Fatalf("CreateAddressBookAndState() error = %v, want %v", err, tc.want)
			}
			if tc.want == nil && (created == nil || created.ID != 9) {
				t.Fatalf("CreateAddressBookAndState() = %#v, want book 9", created)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("sql expectations: %v", err)
			}
		})
	}
}

func TestContactRepoListQueriesAndMoveRollbackOnFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &contactRepo{pool: dbPool{db: db}}
	now := time.Now().UTC()
	birthday := time.Date(1985, 7, 20, 0, 0, 0, 0, time.UTC)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, address_book_id, uid, resource_name, octet_length(raw_vcard), etag, last_modified FROM contacts WHERE address_book_id=$1 AND uid = ANY($2)`)).
		WithArgs(int64(5), sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "octet_length", "etag", "last_modified"}).
			AddRow(int64(1), int64(5), "uid-1", "uid-1", 11, "etag-1", now))
	contacts, err := repo.ListMetadataByUIDs(context.Background(), 5, []string{"uid-1"})
	if err != nil {
		t.Fatalf("ListMetadataByUIDs() error = %v", err)
	}
	if len(contacts) != 1 || contacts[0].BodySize != 11 || contacts[0].RawVCard != "" || contacts[0].ETag != "etag-1" {
		t.Fatalf("ListMetadataByUIDs() = %#v", contacts)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 ORDER BY last_modified DESC`)).
		WithArgs(int64(5)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(2), int64(5), "uid-2", "uid-2", "BEGIN:VCARD", "etag-2", nil, nil, nil, now))
	forBook, err := repo.ListForBook(context.Background(), 5)
	if err != nil {
		t.Fatalf("ListForBook() error = %v", err)
	}
	if len(forBook) != 1 || forBook[0].DisplayName != nil {
		t.Fatalf("ListForBook() = %#v", forBook)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT COUNT(*) FROM contacts WHERE address_book_id=$1`)).
		WithArgs(int64(5)).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 ORDER BY LOWER(COALESCE(display_name, '')) ASC, id ASC LIMIT $2 OFFSET $3`)).
		WithArgs(int64(5), 10, 0).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(3), int64(5), "uid-3", "uid-3", "BEGIN:VCARD", "etag-3", "Alex", nil, nil, now))
	page, err := repo.ListForBookPaginated(context.Background(), 5, 10, 0)
	if err != nil {
		t.Fatalf("ListForBookPaginated() error = %v", err)
	}
	if page.TotalCount != 1 || len(page.Items) != 1 || page.Items[0].DisplayName == nil || *page.Items[0].DisplayName != "Alex" {
		t.Fatalf("ListForBookPaginated() = %#v", page)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`
SELECT c.id, c.address_book_id, c.uid, c.resource_name, c.raw_vcard, c.etag, c.display_name, c.primary_email, c.birthday, c.last_modified
FROM contacts c
JOIN address_books ab ON ab.id = c.address_book_id
WHERE ab.user_id = $1
ORDER BY c.last_modified DESC
LIMIT $2
`)).
		WithArgs(int64(4), 5).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(5), int64(5), "uid-5", "uid-5", "BEGIN:VCARD", "etag-5", "Recent Contact", nil, nil, now))
	recent, err := repo.ListRecentByUser(context.Background(), 4, 5)
	if err != nil {
		t.Fatalf("ListRecentByUser() error = %v", err)
	}
	if len(recent) != 1 || recent[0].UID != "uid-5" {
		t.Fatalf("ListRecentByUser() = %#v", recent)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT COALESCE(MAX(last_modified), '1970-01-01T00:00:00Z') FROM contacts WHERE address_book_id=$1`)).
		WithArgs(int64(5)).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(time.Date(2026, 4, 12, 9, 0, 0, 0, time.FixedZone("CDT", -5*3600))))
	max, err := repo.MaxLastModified(context.Background(), 5)
	if err != nil {
		t.Fatalf("MaxLastModified() error = %v", err)
	}
	if max.Location() != time.UTC || max.Hour() != 14 {
		t.Fatalf("MaxLastModified() = %v", max)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`
SELECT c.id, c.address_book_id, c.uid, c.resource_name, '' AS raw_vcard, c.etag, c.display_name, c.primary_email, c.birthday, c.last_modified
FROM contacts c
JOIN address_books ab ON ab.id = c.address_book_id
WHERE ab.user_id = $1 AND c.birthday IS NOT NULL
ORDER BY c.display_name
LIMIT $2
`)).
		WithArgs(int64(4), 257).
		WillReturnRows(sqlmock.NewRows([]string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}).
			AddRow(int64(7), int64(5), "uid-7", "uid-7", "", "etag-7", "Later Birthday", nil, birthday, now))
	cappedBirthdays, err := repo.ListWithBirthdaysByUserLimit(context.Background(), 4, 257)
	if err != nil {
		t.Fatalf("ListWithBirthdaysByUserLimit() error = %v", err)
	}
	if len(cappedBirthdays) != 1 || cappedBirthdays[0].UID != "uid-7" {
		t.Fatalf("ListWithBirthdaysByUserLimit() = %#v", cappedBirthdays)
	}
	emptyBirthdays, err := repo.ListWithBirthdaysByUserLimit(context.Background(), 4, 0)
	if err != nil {
		t.Fatalf("ListWithBirthdaysByUserLimit(limit 0) error = %v", err)
	}
	if len(emptyBirthdays) != 0 {
		t.Fatalf("ListWithBirthdaysByUserLimit(limit 0) = %#v", emptyBirthdays)
	}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
		"/dav/addressbooks/9": true,
	})
	expectCollectionRowLock(mock, "address_books", 5)
	expectCollectionRowLock(mock, "address_books", 9)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "uid-rollback").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("legacy-name"))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(9), "uid-rollback").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(9), "renamed-contact", "uid-rollback").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(9), "uid-rollback").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE address_book_id=$3 AND uid=$4`)).
		WithArgs(int64(9), "renamed-contact", int64(5), "uid-rollback").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`)).
		WithArgs(int64(5), "uid-rollback", "legacy-name").
		WillReturnError(errors.New("tombstone failed"))
	mock.ExpectRollback()
	if err := repo.MoveToAddressBook(context.Background(), 5, 9, "uid-rollback", "renamed-contact"); err == nil || err.Error() != "tombstone failed" {
		t.Fatalf("MoveToAddressBook() error = %v", err)
	}

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 AND uid=$2`)).
		WithArgs(int64(5), "missing").
		WillReturnError(sql.ErrNoRows)
	got, err := repo.GetByUID(context.Background(), 5, "missing")
	if err != nil {
		t.Fatalf("GetByUID() error = %v", err)
	}
	if got != nil {
		t.Fatalf("GetByUID() = %#v, want nil", got)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestACLRepoSetACLPreservesCreatedAtForUnchangedEntries(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &aclRepo{pool: dbPool{db: db}}
	resourcePath := "/dav/calendars/1"
	createdAt := time.Date(2024, time.June, 1, 12, 0, 0, 0, time.UTC)

	mock.ExpectBegin()
	expectCollectionNamingRead(mock, "calendars", 1, "Work")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":             false,
		"/dav/calendars":   false,
		"/dav/calendars/1": true,
		collectionSegmentLockPath(CollectionKindCalendar, "Work"): true,
	})
	expectCollectionNamingRead(mock, "calendars", 1, "Work")
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = $1 ORDER BY ace_order, id`)).
		WithArgs(resourcePath).
		WillReturnRows(sqlmock.NewRows([]string{"id", "resource_path", "principal_href", "is_grant", "privilege", "ace_order", "created_at"}).
			AddRow(int64(1), resourcePath, "/dav/principals/2/", true, "read", 0, createdAt))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path = $1`)).
		WithArgs(resourcePath).
		WillReturnResult(sqlmock.NewResult(0, 1))
	expectACLInsert(mock, resourcePath, []string{"/dav/principals/2/", "/dav/principals/2/"}, []bool{true, true}, []string{"read", "write"},
		firstCreatedAt(createdAt))
	expectCollectionRowLock(mock, "calendars", 1)
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('calcard.defer_calendar_ctag', $1::bigint::text, true)`)).
		WithArgs(int64(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET last_modified = NOW() WHERE calendar_id = $1`)).
		WithArgs(int64(1)).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('calcard.defer_calendar_ctag', '', true)`)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err = repo.SetACL(context.Background(), resourcePath, []ACLEntry{
		{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write"},
	})
	if err != nil {
		t.Fatalf("SetACL() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestACLRepoSetACLTouchesOnlyAffectedCalendarObjectSyncState(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &aclRepo{pool: dbPool{db: db}}
	resourcePath := "/dav/calendars/1/event-1"

	mock.ExpectBegin()
	expectCollectionNamingRead(mock, "calendars", 1, "")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                     false,
		"/dav/calendars":           false,
		"/dav/calendars/1":         true,
		"/dav/calendars/1/event-1": true,
	})
	expectCollectionNamingRead(mock, "calendars", 1, "")
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = $1 ORDER BY ace_order, id`)).
		WithArgs(resourcePath).
		WillReturnRows(sqlmock.NewRows([]string{"id", "resource_path", "principal_href", "is_grant", "privilege", "ace_order", "created_at"}))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path = $1`)).
		WithArgs(resourcePath).
		WillReturnResult(sqlmock.NewResult(0, 0))
	expectACLInsert(mock, resourcePath, []string{"/dav/principals/2/"}, []bool{false}, []string{"read"}, sqlmock.AnyArg())
	expectCollectionRowLock(mock, "calendars", 1)
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('calcard.defer_calendar_ctag', $1::bigint::text, true)`)).
		WithArgs(int64(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET last_modified = NOW() WHERE calendar_id = $1 AND object_acl_path = ANY($2)`)).
		WithArgs(int64(1), pq.Array([]string{resourcePath})).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('calcard.defer_calendar_ctag', '', true)`)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err = repo.SetACL(context.Background(), resourcePath, []ACLEntry{
		{PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
	})
	if err != nil {
		t.Fatalf("SetACL() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestLockRepoCreateRejectsDepthInfinityWhenDescendantLocked(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &lockRepo{pool: dbPool{db: db}}
	expiresAt := time.Now().Add(time.Hour)

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
	})
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT lock_scope FROM locks WHERE resource_path = $1 AND expires_at > clock_timestamp()`)).
		WithArgs("/dav/addressbooks/5").
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT lock_scope FROM locks WHERE resource_path = ANY($1) AND depth = 'infinity' AND expires_at > clock_timestamp()`)).
		WithArgs(sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}))
	mock.ExpectQuery(regexp.QuoteMeta(lockDescendantScopeQuery)).
		WithArgs(`/dav/addressbooks/5/`, `/dav/addressbooks/50`).
		WillReturnRows(sqlmock.NewRows([]string{"lock_scope"}).AddRow("exclusive"))
	mock.ExpectRollback()

	_, err = repo.Create(context.Background(), Lock{
		Token:          "opaquelocktoken:new",
		ResourcePath:   "/dav/addressbooks/5",
		UserID:         1,
		LockScope:      "exclusive",
		LockType:       "write",
		Depth:          "infinity",
		TimeoutSeconds: 3600,
		ExpiresAt:      expiresAt,
	})
	if err != ErrLockConflict {
		t.Fatalf("Create() error = %v, want ErrLockConflict", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestLockRepoCreateRejectsInvalidDepth(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &lockRepo{pool: dbPool{db: db}}

	_, err = repo.Create(context.Background(), Lock{
		Token:          "opaquelocktoken:bad-depth",
		ResourcePath:   "/dav/addressbooks/5/alice.vcf",
		UserID:         1,
		LockScope:      "exclusive",
		LockType:       "write",
		Depth:          "1",
		TimeoutSeconds: 3600,
		ExpiresAt:      time.Now().Add(time.Hour),
	})
	if err == nil {
		t.Fatal("Create() error = nil, want invalid depth error")
	}
	if !strings.Contains(err.Error(), "invalid lock depth") {
		t.Fatalf("Create() error = %v, want invalid lock depth", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreMoveEventAndStateRunsInSingleTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)

	mock.ExpectBegin()
	expectMemberACLRead(mock, "/dav/calendars/2/event", "/dav/calendars/3/moved")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                   false,
		"/dav/calendars":         false,
		"/dav/calendars/2":       true,
		"/dav/calendars/3":       true,
		"/dav/calendars/2/event": true,
		"/dav/calendars/3/moved": true,
	})
	expectMemberACLRead(mock, "/dav/calendars/2/event", "/dav/calendars/3/moved")
	expectIdentityLocks(mock, "calendar-object:2:uid:event", "calendar-object:3:name:moved", "calendar-object:3:uid:event")
	expectCollectionRowLock(mock, "calendars", 2)
	expectCollectionRowLock(mock, "calendars", 3)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(2), "event").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("event"))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(3), "event").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE calendar_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(3), "moved", "event").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(3), "event").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET calendar_id=$1, resource_name=$2, last_modified=NOW() WHERE calendar_id=$3 AND uid=$4`)).
		WithArgs(int64(3), "moved", int64(2), "event").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`)).
		WithArgs(int64(2), "event", "event").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(2)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	expectDAVStateMove(mock, "/dav/calendars/2/event", "/dav/calendars/3/moved")
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND resource_name=$3`)).
		WithArgs("event", int64(3), "moved").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err = st.MoveEventAndState(context.Background(), 2, 3, "event", "moved", "/dav/calendars/2/event", "/dav/calendars/3/moved", "replaced-uid")
	if err != nil {
		t.Fatalf("MoveEventAndState() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreMoveEventAndStateRollsBackWhenStateRebindFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)

	mock.ExpectBegin()
	expectMemberACLRead(mock, "/dav/calendars/2/event", "/dav/calendars/3/moved")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                   false,
		"/dav/calendars":         false,
		"/dav/calendars/2":       true,
		"/dav/calendars/3":       true,
		"/dav/calendars/2/event": true,
		"/dav/calendars/3/moved": true,
	})
	expectMemberACLRead(mock, "/dav/calendars/2/event", "/dav/calendars/3/moved")
	expectIdentityLocks(mock, "calendar-object:2:uid:event", "calendar-object:3:name:moved", "calendar-object:3:uid:event")
	expectCollectionRowLock(mock, "calendars", 2)
	expectCollectionRowLock(mock, "calendars", 3)
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(2), "event").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}).AddRow("event"))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(3), "event").
		WillReturnRows(sqlmock.NewRows([]string{"resource_name"}))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE calendar_id=$1 AND resource_name=$2 AND uid<>$3`)).
		WithArgs(int64(3), "moved", "event").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM events WHERE calendar_id=$1 AND uid=$2`)).
		WithArgs(int64(3), "event").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET calendar_id=$1, resource_name=$2, last_modified=NOW() WHERE calendar_id=$3 AND uid=$4`)).
		WithArgs(int64(3), "moved", int64(2), "event").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`)).
		WithArgs(int64(2), "event", "event").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(2)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path=$1`)).
		WithArgs("/dav/calendars/3/moved").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE acl_entries SET resource_path=$1 WHERE resource_path=$2`)).
		WithArgs("/dav/calendars/3/moved", "/dav/calendars/2/event").
		WillReturnError(errors.New("acl move failed"))
	mock.ExpectRollback()

	err = st.MoveEventAndState(context.Background(), 2, 3, "event", "moved", "/dav/calendars/2/event", "/dav/calendars/3/moved", "")
	if err == nil {
		t.Fatal("MoveEventAndState() error = nil, want error")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreUpdateAndMoveEventAndStateRunsInSingleTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	start := time.Date(2026, 7, 24, 10, 0, 0, 0, time.UTC)
	end := start.Add(30 * time.Minute)
	summary := "Updated"
	event := Event{
		CalendarID:   3,
		UID:          "event",
		ResourceName: "custom.ics",
		RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Updated\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
		ETag:         "new-etag",
		WriteMetadata: &EventWriteMetadata{
			Summary: &summary,
			DTStart: &start,
			DTEnd:   &end,
		},
	}

	mock.ExpectBegin()
	expectMemberACLRead(mock, "/dav/calendars/2/custom.ics", "/dav/calendars/3/custom.ics")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                        false,
		"/dav/calendars":              false,
		"/dav/calendars/2":            true,
		"/dav/calendars/3":            true,
		"/dav/calendars/2/custom.ics": true,
		"/dav/calendars/3/custom.ics": true,
	})
	expectMemberACLRead(mock, "/dav/calendars/2/custom.ics", "/dav/calendars/3/custom.ics")
	expectIdentityLocks(mock, "calendar-object:2:name:custom.ics", "calendar-object:2:uid:event", "calendar-object:3:name:custom.ics", "calendar-object:3:uid:event")
	expectCollectionRowLock(mock, "calendars", 2)
	expectCollectionRowLock(mock, "calendars", 3)
	expectSourceEventRow(mock, 2, "event", "custom.ics", "old-raw", "old-etag")
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE events SET
calendar_id=$1, resource_name=$2, raw_ical=$3, etag=$4,
summary=$5, description=$6, location=$7, dtstart=$8, dtend=$9,
all_day=$10, recurrence_start=$11, recurrence_until=$12, last_modified=NOW()
WHERE calendar_id=$13 AND uid=$14`)).
		WithArgs(int64(3), "custom.ics", event.RawICAL, "new-etag", &summary, nil, nil, &start, &end, false, nil, nil, int64(2), "event").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`)).
		WithArgs(int64(2), "event", "custom.ics").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(2)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	expectDAVStateMove(mock, "/dav/calendars/2/custom.ics", "/dav/calendars/3/custom.ics")
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND resource_name=$3`)).
		WithArgs("event", int64(3), "custom.ics").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err = st.UpdateAndMoveEventAndState(
		context.Background(),
		2,
		DAVResourceState{Exists: true, UID: "event", ResourceName: "custom.ics", ETag: "old-etag", RawData: "old-raw"},
		event,
		"/dav/calendars/2/custom.ics",
		"/dav/calendars/3/custom.ics",
		nil,
	)
	if err != nil {
		t.Fatalf("UpdateAndMoveEventAndState() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreUpdateAndMoveEventAndStateRollsBackOnDAVStateFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	event := Event{
		CalendarID:    3,
		UID:           "event",
		ResourceName:  "event",
		RawICAL:       "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
		ETag:          "new-etag",
		WriteMetadata: &EventWriteMetadata{},
	}

	mock.ExpectBegin()
	expectMemberACLRead(mock, "/dav/calendars/2/event", "/dav/calendars/3/event")
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                   false,
		"/dav/calendars":         false,
		"/dav/calendars/2":       true,
		"/dav/calendars/3":       true,
		"/dav/calendars/2/event": true,
		"/dav/calendars/3/event": true,
	})
	expectMemberACLRead(mock, "/dav/calendars/2/event", "/dav/calendars/3/event")
	expectIdentityLocks(mock, "calendar-object:2:name:event", "calendar-object:2:uid:event", "calendar-object:3:name:event", "calendar-object:3:uid:event")
	expectCollectionRowLock(mock, "calendars", 2)
	expectCollectionRowLock(mock, "calendars", 3)
	expectSourceEventRow(mock, 2, "event", "event", "old-raw", "old-etag")
	mock.ExpectExec(`UPDATE events SET`).
		WithArgs(int64(3), "event", event.RawICAL, "new-etag", nil, nil, nil, nil, nil, false, nil, nil, int64(2), "event").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`INSERT INTO deleted_resources`).
		WithArgs(int64(2), "event", "event").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(`UPDATE calendars SET ctag`).
		WithArgs(int64(2)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM acl_entries`).WithArgs("/dav/calendars/3/event").WillReturnError(errors.New("state failure"))
	mock.ExpectRollback()

	err = st.UpdateAndMoveEventAndState(
		context.Background(),
		2,
		DAVResourceState{Exists: true, UID: "event", ResourceName: "event", ETag: "old-etag", RawData: "old-raw"},
		event,
		"/dav/calendars/2/event",
		"/dav/calendars/3/event",
		nil,
	)
	if err == nil {
		t.Fatal("UpdateAndMoveEventAndState() error = nil, want rollback error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreMoveContactAndStateRunsInSingleTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}

	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
		"/dav/addressbooks/6": true,
	})
	for _, key := range []string{"contact-object:5:name:alice", "contact-object:5:uid:alice", "contact-object:6:name:moved", "contact-object:6:uid:alice"} {
		mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock(hashtext($1))`)).WithArgs(key).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	expectCollectionRowLock(mock, "address_books", 5)
	expectCollectionRowLock(mock, "address_books", 6)
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(5), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(5), "alice", "alice", "", "", nil, nil, nil, now))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(6), "moved").WillReturnRows(sqlmock.NewRows(contactColumns))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND uid=\$2 FOR UPDATE`).
		WithArgs(int64(6), "alice").WillReturnRows(sqlmock.NewRows(contactColumns))
	mock.ExpectQuery(regexp.QuoteMeta(`UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE id=$3 RETURNING `)+`.*`).
		WithArgs(int64(6), "moved", int64(10)).
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(6), "alice", "moved", "", "", nil, nil, nil, now))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`)).
		WithArgs(int64(5), "alice", "alice").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE address_books SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`)).
		WithArgs(int64(5)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	expectDAVStateMove(mock, "/dav/addressbooks/5/alice", "/dav/addressbooks/6/moved")
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND resource_name=$3`)).
		WithArgs("contact", int64(6), "moved").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err = st.MoveContactAndState(context.Background(), 5, 6, "alice", "moved", "/dav/addressbooks/5/alice", "/dav/addressbooks/6/moved", "", ContactTransferExpectation{Source: DAVResourceState{Exists: true, UID: "alice", ResourceName: "alice"}, Overwrite: true}, nil)
	if err != nil {
		t.Fatalf("MoveContactAndState() error = %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestStoreMoveContactAndStateRejectsLateDestinationUIDConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	st := New(db)
	now := time.Now().UTC()
	contactColumns := []string{"id", "address_book_id", "uid", "resource_name", "raw_vcard", "etag", "display_name", "primary_email", "birthday", "last_modified"}
	mock.ExpectBegin()
	expectDAVPathLocks(mock, map[string]bool{
		"/dav":                false,
		"/dav/addressbooks":   false,
		"/dav/addressbooks/5": true,
		"/dav/addressbooks/6": true,
	})
	for _, key := range []string{"contact-object:5:name:alice", "contact-object:5:uid:alice", "contact-object:6:name:moved", "contact-object:6:uid:alice"} {
		mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock(hashtext($1))`)).WithArgs(key).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	expectCollectionRowLock(mock, "address_books", 5)
	expectCollectionRowLock(mock, "address_books", 6)
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(5), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(10), int64(5), "alice", "alice", "", "", nil, nil, nil, now))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).
		WithArgs(int64(6), "moved").WillReturnRows(sqlmock.NewRows(contactColumns))
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND uid=\$2 FOR UPDATE`).
		WithArgs(int64(6), "alice").
		WillReturnRows(sqlmock.NewRows(contactColumns).AddRow(int64(11), int64(6), "alice", "other-path", "", "", nil, nil, nil, now))
	mock.ExpectRollback()

	err = st.MoveContactAndState(context.Background(), 5, 6, "alice", "moved", "/dav/addressbooks/5/alice", "/dav/addressbooks/6/moved", "", ContactTransferExpectation{Source: DAVResourceState{Exists: true, UID: "alice", ResourceName: "alice"}, Overwrite: true}, nil)
	if err != ErrConflict {
		t.Fatalf("MoveContactAndState() error = %v, want ErrConflict", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

// expectCollectionRowLocks matches the ascending-id collection row locks a
// member transfer takes so its ctag updates cannot deadlock against a transfer
// running the other way.
func expectDAVStateMove(mock sqlmock.Sqlmock, fromPath, toPath string) {
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path=$1`)).
		WithArgs(toPath).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE acl_entries SET resource_path=$1 WHERE resource_path=$2`)).
		WithArgs(toPath, fromPath).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM locks WHERE resource_path=$1`)).
		WithArgs(fromPath).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM dav_dead_properties WHERE resource_path=$1`)).
		WithArgs(toPath).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE dav_dead_properties SET resource_path=$1, updated_at=NOW() WHERE resource_path=$2`)).
		WithArgs(toPath, fromPath).
		WillReturnResult(sqlmock.NewResult(0, 1))
}

// expectIdentityLocks asserts one advisory lock per identity key, in the
// order given.
func expectIdentityLocks(mock sqlmock.Sqlmock, keys ...string) {
	for _, key := range keys {
		mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock(hashtext($1))`)).
			WithArgs(key).WillReturnResult(sqlmock.NewResult(0, 1))
	}
}

// expectDAVObjectIdentityLocks asserts the identity locks of one object, taken
// in one statement in sorted order.
func expectDAVObjectIdentityLocks(mock sqlmock.Sqlmock, kind string, collectionID int64, resourceName, uid string) {
	keys := []string{
		fmt.Sprintf("%s:%d:name:%s", kind, collectionID, resourceName),
		fmt.Sprintf("%s:%d:uid:%s", kind, collectionID, uid),
	}
	slices.Sort(keys)
	mock.ExpectExec(regexp.QuoteMeta(davObjectIdentityLockQuery)).
		WithArgs(pq.Array(keys)).WillReturnResult(sqlmock.NewResult(0, 1))
}

// latestSchemaVersion is the version of the newest migration and the one
// db.sql seeds: the schema the store's queries are written against. It is the
// one place the tests name it, so a schema change bumps it here alone.
const latestSchemaVersion = "v1.3.0"

// baselineSchemaVersionRow is the version db.sql seeds, which every migration
// test below asserts against: a fresh install and one upgraded through the
// newest migration have to report the same schema version.
const baselineSchemaVersionRow = "VALUES ('version', '" + latestSchemaVersion + "')"

// TestCalendarPropertyColumnsMigration pins that the migration and the flattened
// baseline schema both add the columns the calendar live properties are read
// from, so a deployment upgraded by migration and one created from db.sql agree.
func TestCalendarPropertyColumnsMigration(t *testing.T) {
	sources := map[string][]string{
		"../../migrations/v1.2.0.sql": {
			"ALTER TABLE calendars ADD COLUMN IF NOT EXISTS description_lang TEXT",
			"ALTER TABLE calendars ADD COLUMN IF NOT EXISTS supported_components TEXT[]",
			"UPDATE application SET value = 'v1.2.0'",
		},
		"../../db.sql": {
			"ALTER TABLE calendars ADD COLUMN IF NOT EXISTS description_lang TEXT",
			"ALTER TABLE calendars ADD COLUMN IF NOT EXISTS supported_components TEXT[]",
			baselineSchemaVersionRow,
		},
	}
	for path, expected := range sources {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s) error = %v", path, err)
		}
		for _, want := range expected {
			if !strings.Contains(string(contents), want) {
				t.Errorf("%s is missing %q", path, want)
			}
		}
	}
}

// The migration and the baseline schema both add the columns the languages of
// property values are kept in, each nullable and without a default, so no
// stored row is rewritten.
func TestPropertyLanguageColumnsMigration(t *testing.T) {
	for _, path := range []string{"../../migrations/v1.3.0.sql", "../../db.sql"} {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s) error = %v", path, err)
		}
		for _, want := range []string{
			"ALTER TABLE calendars ADD COLUMN IF NOT EXISTS name_lang TEXT;",
			"ALTER TABLE address_books ADD COLUMN IF NOT EXISTS display_name_lang TEXT;",
			"ALTER TABLE address_books ADD COLUMN IF NOT EXISTS description_lang TEXT;",
			"ALTER TABLE dav_dead_properties ADD COLUMN IF NOT EXISTS lang TEXT;",
		} {
			if !strings.Contains(string(contents), want) {
				t.Errorf("%s is missing %q", path, want)
			}
		}
	}
}

func TestACLOrderAndDigestCredentialMigrationMatchesBaselineSchema(t *testing.T) {
	sources := map[string][]string{
		"../../migrations/v1.2.0.sql": {
			"ALTER TABLE acl_entries ADD COLUMN IF NOT EXISTS ace_order INTEGER NOT NULL DEFAULT 0",
			// Denials first: an unordered ACL was read deny-first, an ordered one
			// is read first-match, and ordering by age alone would let an older
			// blanket grant answer ahead of the denial that suppressed it.
			"ROW_NUMBER() OVER (PARTITION BY resource_path ORDER BY is_grant, created_at, id)",
			// And only on the upgrade that introduces the column, so an
			// installation already carrying ACL orderings keeps them.
			"IF backfill_needed THEN",
			"attrelid = 'acl_entries'::regclass",
			"DROP INDEX IF EXISTS idx_acl_unique",
			"CREATE INDEX IF NOT EXISTS idx_acl_resource_order ON acl_entries(resource_path, ace_order, id)",
			"ALTER TABLE app_passwords ADD COLUMN IF NOT EXISTS digest_md5_ha1 TEXT",
			"ALTER TABLE app_passwords ADD COLUMN IF NOT EXISTS digest_sha256_ha1 TEXT",
			"CREATE TABLE IF NOT EXISTS digest_nonce_counts",
			// The whole of the uint32 nc range validateDAVDigest accepts has to fit.
			"nonce_count BIGINT NOT NULL",
			"PRIMARY KEY (token_id, nonce, nonce_count)",
			"UPDATE application SET value = 'v1.2.0'",
		},
		"../../db.sql": {
			"ace_order INTEGER NOT NULL DEFAULT 0",
			"DROP INDEX IF EXISTS idx_acl_unique",
			"CREATE INDEX IF NOT EXISTS idx_acl_resource_order ON acl_entries(resource_path, ace_order, id)",
			"digest_md5_ha1 TEXT NULL",
			"digest_sha256_ha1 TEXT NULL",
			"CREATE TABLE IF NOT EXISTS digest_nonce_counts",
			"nonce_count BIGINT NOT NULL",
			"PRIMARY KEY (token_id, nonce, nonce_count)",
			baselineSchemaVersionRow,
		},
	}
	for path, expected := range sources {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s) error = %v", path, err)
		}
		for _, want := range expected {
			if !strings.Contains(string(contents), want) {
				t.Errorf("%s is missing %q", path, want)
			}
		}
	}
}

// A PostgreSQL expression index only serves a predicate that spells the
// expression verbatim, so the two COALESCE tails have to read the same in the
// migration, the baseline schema, and ListForCalendarFiltered. Drift costs the
// index silently: the range falls out of the index scan and back into a filter.
func TestTimeRangeIndexMigrationMatchesBaselineSchema(t *testing.T) {
	startIndex := "CREATE INDEX IF NOT EXISTS idx_events_recurrence_start\n    ON events (calendar_id, COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz))"
	untilIndex := "CREATE INDEX IF NOT EXISTS idx_events_recurrence_until\n    ON events (calendar_id, COALESCE(recurrence_until, dtend, 'infinity'::timestamptz))"

	sources := map[string][]string{
		"../../migrations/v1.2.0.sql": {
			"DROP INDEX IF EXISTS idx_events_recurrence_start",
			"DROP INDEX IF EXISTS idx_events_recurrence_until",
			startIndex,
			untilIndex,
			"UPDATE application SET value = 'v1.2.0'",
		},
		"../../db.sql": {
			startIndex,
			untilIndex,
			baselineSchemaVersionRow,
		},
		"postgres.go": {
			"COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz) <= ",
			"COALESCE(recurrence_until, dtend, 'infinity'::timestamptz) >= ",
		},
	}
	for path, expected := range sources {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s) error = %v", path, err)
		}
		for _, want := range expected {
			if !strings.Contains(string(contents), want) {
				t.Errorf("%s is missing %q", path, want)
			}
		}
	}
}

// Each keyset index exists for the statements that page a collection, so the
// indexes and every one of those statements are pinned together. Two things have
// to stay in step or the read silently drops back onto the primary key, which
// stays correct while costing the whole table: the row-comparison cursor, which
// is what the primary key cannot answer as an index bound, and the ORDER BY that
// names the leading column so the index provides the order. The trailing filter
// columns are pinned for the same reason -- without them the predicate moves off
// the index tuple and back onto the heap.
//
// The collection equality is pinned for a different reason, and a stronger one:
// it is not a duplicate of the row comparison but the clause that scopes the read
// to one collection. `(collection, id) > ($1, $2)` on its own also admits every
// row of every collection whose id is higher, which is another user's data, so
// removing the equality as redundant would turn a paged read into a cross-
// collection one.
func TestKeysetIndexMigrationMatchesBaselineSchema(t *testing.T) {
	eventsIndex := "idx_events_calendar_keyset ON events (\n    calendar_id, id,\n" +
		"    COALESCE(recurrence_until, dtend, 'infinity'::timestamptz),\n" +
		"    COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz))"
	contactsIndex := "idx_contacts_book_keyset ON contacts (address_book_id, id)"

	sources := map[string][]string{
		"../../migrations/v1.2.0.sql": {
			eventsIndex,
			contactsIndex,
			"DROP INDEX IF EXISTS idx_events_calendar_keyset",
			"DROP INDEX IF EXISTS idx_contacts_book_keyset",
			"CREATE INDEX IF NOT EXISTS idx_events_change_stream ON events (calendar_id, last_modified, id)",
			"CREATE INDEX IF NOT EXISTS idx_contacts_change_stream ON contacts (address_book_id, last_modified, id)",
			"CREATE INDEX IF NOT EXISTS idx_deleted_resources_change_stream\n    ON deleted_resources (resource_type, collection_id, deleted_at, id)",
			"DROP INDEX IF EXISTS idx_events_last_modified",
			"DROP INDEX IF EXISTS idx_contacts_last_modified",
			"DROP INDEX IF EXISTS idx_deleted_resources_lookup",
			"DROP INDEX IF EXISTS idx_deleted_resources_keyset",
			"DROP INDEX IF EXISTS idx_events_calendar_id",
			"DROP INDEX IF EXISTS idx_contacts_address_book_id",
			"UPDATE application SET value = 'v1.2.0'",
		},
		"../../db.sql": {
			"CREATE INDEX idx_events_calendar_keyset ON events(\n    calendar_id, id,\n" +
				"    COALESCE(recurrence_until, dtend, 'infinity'::timestamptz),\n" +
				"    COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz));",
			"CREATE INDEX idx_contacts_book_keyset ON contacts(address_book_id, id);",
			"CREATE INDEX idx_events_change_stream ON events(calendar_id, last_modified, id);",
			"CREATE INDEX idx_contacts_change_stream ON contacts(address_book_id, last_modified, id);",
			"CREATE INDEX idx_deleted_resources_change_stream ON deleted_resources(resource_type, collection_id, deleted_at, id);",
			baselineSchemaVersionRow,
		},
		"postgres.go": {
			"FROM contacts WHERE address_book_id=$1 AND (address_book_id, id) > ($1, $2) ORDER BY address_book_id ASC, id ASC LIMIT $3",
		},
		// The change-stream reads lead their row comparison and ORDER BY with
		// the collection columns of the change-stream indexes, so the cursor is
		// one index bound and the index provides the order.
		"sync_changes.go": {
			"FROM events WHERE calendar_id=$1 AND (calendar_id, last_modified, id) > ($1, $2, $3) ORDER BY calendar_id ASC, last_modified ASC, id ASC LIMIT $4",
			"FROM contacts WHERE address_book_id=$1 AND (address_book_id, last_modified, id) > ($1, $2, $3) ORDER BY address_book_id ASC, last_modified ASC, id ASC LIMIT $4",
			"FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND (resource_type, collection_id, deleted_at, id) > ($1, $2, $3, $4) ORDER BY resource_type ASC, collection_id ASC, deleted_at ASC, id ASC LIMIT $5",
		},
	}
	for path, expected := range sources {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s) error = %v", path, err)
		}
		for _, want := range expected {
			if !strings.Contains(string(contents), want) {
				t.Errorf("%s is missing %q", path, want)
			}
		}
	}
}

// db.sql must not still create an index the newest migration drops, or a fresh
// install carries one an upgraded deployment does not.
func TestBaselineSchemaDropsSupersededIndexes(t *testing.T) {
	contents, err := os.ReadFile("../../db.sql")
	if err != nil {
		t.Fatalf("ReadFile(db.sql) error = %v", err)
	}
	for _, superseded := range []string{
		"CREATE INDEX idx_events_calendar_id ON events(calendar_id);",
		"CREATE INDEX idx_contacts_address_book_id ON contacts(address_book_id);",
	} {
		if strings.Contains(string(contents), superseded) {
			t.Errorf("db.sql still creates %q, which the keyset migration drops", superseded)
		}
	}
}

func TestDeleteMissingDAVResourceState(t *testing.T) {
	for _, kind := range []string{"event", "contact"} {
		t.Run(kind, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			st := New(db)
			mock.ExpectBegin()
			if kind == "event" {
				expectMemberACLRead(mock, "/dav/calendars/7/missing")
			}
			table, collection := "events", "calendar_id"
			collectionTable, lockSet := "calendars", map[string]bool{
				"/dav":             false,
				"/dav/calendars":   false,
				"/dav/calendars/7": true,
			}
			if kind == "contact" {
				table, collection = "contacts", "address_book_id"
				collectionTable, lockSet = "address_books", map[string]bool{
					"/dav":                false,
					"/dav/addressbooks":   false,
					"/dav/addressbooks/7": true,
				}
			}
			expectDAVPathLocks(mock, lockSet)
			if kind == "event" {
				expectMemberACLRead(mock, "/dav/calendars/7/missing")
			}
			expectCollectionRowLock(mock, collectionTable, 7)
			mock.ExpectQuery("SELECT .* FROM "+table+" WHERE "+collection+`=\$1 AND resource_name=\$2 FOR UPDATE`).WithArgs(int64(7), "").WillReturnRows(sqlmock.NewRows([]string{"id"}))
			mock.ExpectRollback()
			defer func() {
				if value := recover(); value != nil {
					t.Errorf("missing resource panicked: %v", value)
				}
			}()
			if kind == "event" {
				err = st.DeleteEventAndState(context.Background(), 7, DAVResourceState{}, "/dav/calendars/7/missing", nil)
			} else {
				err = st.DeleteContactAndState(context.Background(), 7, DAVResourceState{}, "/dav/addressbooks/7/missing", nil)
			}
			if !errors.Is(err, ErrResourceStateChanged) {
				t.Fatalf("error = %v, want ErrResourceStateChanged", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTransferContactMissingSourceState(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectQuery(`SELECT .* FROM contacts WHERE address_book_id=\$1 AND resource_name=\$2 FOR UPDATE`).WithArgs(int64(7), "").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectRollback()
	defer func() {
		tx.Rollback()
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	}()
	defer func() {
		if value := recover(); value != nil {
			t.Errorf("missing source panicked: %v", value)
		}
	}()
	_, _, err = transferContactTx(context.Background(), tx, contactTransferMove, 7, 8, "missing", "missing", "", "", ContactTransferExpectation{})
	if !errors.Is(err, ErrResourceStateChanged) {
		t.Fatalf("error = %v, want ErrResourceStateChanged", err)
	}
}

// Consume reports the replay, and it does so from the row count rather than a
// read: two instances handed the same captured header race here, and only the
// insert that changed a row may authenticate.
func TestDigestNonceRepoConsumeReportsFirstClaimAndReplay(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := &digestNonceRepo{pool: dbPool{db: db}}
	expiresAt := time.Date(2026, time.August, 3, 12, 5, 0, 0, time.UTC)
	const insert = `INSERT INTO digest_nonce_counts (token_id, nonce, nonce_count, expires_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (token_id, nonce, nonce_count) DO NOTHING`

	tests := []struct {
		name     string
		affected int64
		want     bool
	}{
		{name: "first claim", affected: 1, want: true},
		{name: "replay", affected: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock.ExpectExec(regexp.QuoteMeta(insert)).
				WithArgs(int64(7), "nonce-value", int64(1), expiresAt).
				WillReturnResult(sqlmock.NewResult(0, tt.affected))

			claimed, err := repo.Consume(context.Background(), 7, "nonce-value", 1, expiresAt)
			if err != nil {
				t.Fatalf("Consume() error = %v", err)
			}
			if claimed != tt.want {
				t.Fatalf("Consume() = %v, want %v", claimed, tt.want)
			}
		})
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestDigestNonceRepoConsumeReturnsTheStoreError(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	mock.ExpectExec(`INSERT INTO digest_nonce_counts`).WillReturnError(errors.New("database unreachable"))

	claimed, err := (&digestNonceRepo{pool: dbPool{db: db}}).Consume(context.Background(), 7, "nonce-value", 1, time.Now())
	if err == nil {
		t.Fatal("Consume() error = nil, want the store error")
	}
	if claimed {
		t.Fatal("Consume() claimed the count despite the store failing")
	}
}

// A calendar collection accepts only the component types its
// CALDAV:supported-calendar-component-set names, and a collection that set none
// of its own falls back to the server default RFC 4791 Section 5.2.3 makes the
// meaning of an absent property. The rule lives on the model because both the
// DAV handlers and the UI write into these collections and have to apply the
// same one.
func TestCalendarAcceptsComponent(t *testing.T) {
	tests := []struct {
		name      string
		supported []string
		component string
		want      bool
	}{
		{name: "no restriction accepts the default set", supported: nil, component: "VEVENT", want: true},
		{name: "no restriction accepts VTODO", supported: nil, component: "VTODO", want: true},
		{name: "no restriction accepts VJOURNAL", supported: nil, component: "VJOURNAL", want: true},
		{name: "no restriction accepts VFREEBUSY", supported: nil, component: "VFREEBUSY", want: true},
		// VTIMEZONE is outside the default set: Section 5.2.3 admits it only
		// from a server that stores VTIMEZONE-only object resources.
		{name: "no restriction refuses VTIMEZONE", supported: nil, component: "VTIMEZONE", want: false},
		{name: "a restriction admits what it names", supported: []string{"VTODO"}, component: "VTODO", want: true},
		{name: "a restriction refuses what it omits", supported: []string{"VTODO"}, component: "VEVENT", want: false},
		{name: "component names are case-insensitive", supported: []string{"VTODO"}, component: "vtodo", want: true},
		// An explicitly empty set is a restriction that names nothing, which is
		// not the same as carrying no restriction at all.
		{name: "an empty restriction accepts nothing", supported: []string{}, component: "VEVENT", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calendar := Calendar{SupportedComponents: tt.supported}
			if got := calendar.AcceptsComponent(tt.component); got != tt.want {
				t.Errorf("AcceptsComponent(%q) with %#v = %v, want %v", tt.component, tt.supported, got, tt.want)
			}
		})
	}
}

// expectCreatedEventStateCleared expects an event repository write to look
// for an event with uid in the calendar and, finding none, clear the ACL
// entries and dead properties stored at the path it creates resourceName at.
func expectCreatedEventStateCleared(mock sqlmock.Sqlmock, calendarID int64, uid, resourceName string, exists bool) {
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT EXISTS (SELECT 1 FROM events WHERE calendar_id = $1 AND uid = $2)`)).
		WithArgs(calendarID, uid).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(exists))
	if exists {
		return
	}
	statePath := fmt.Sprintf("/dav/calendars/%d/%s", calendarID, resourceName)
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM acl_entries WHERE resource_path=$1`)).
		WithArgs(statePath).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM dav_dead_properties WHERE resource_path=$1`)).
		WithArgs(statePath).
		WillReturnResult(sqlmock.NewResult(0, 0))
}

// A path lock PostgreSQL refuses to break a deadlock leaves the transaction
// to be run again, as a state that changed under it does: the error is
// ErrResourceStateChanged, which the write paths answer by reading again,
// and not a server failure.
func TestDAVPathLockDeadlockIsAResourceStateChange(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()
	mock.ExpectExec(regexp.QuoteMeta(davPathLockQuery)).WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
	err = acquireDAVPathLocks(context.Background(), db, "/dav/calendars/5")
	var pqErr *pq.Error
	if !errors.Is(err, ErrResourceStateChanged) || !errors.As(err, &pqErr) {
		t.Fatalf("acquireDAVPathLocks() error = %v, want ErrResourceStateChanged wrapping the deadlock", err)
	}
}
