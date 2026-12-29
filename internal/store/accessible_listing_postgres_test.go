package store

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// The listings as they read before they were driven from the user's own
// collections and ACL entries: every other tenant's collections were tested
// against the same access predicates. The rewritten listings must return what
// these return for every user.
var (
	referenceListAccessibleCalendarsQuery = `
SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,
       u.primary_email as owner_email,
       CASE WHEN c.user_id = $1 THEN FALSE ELSE TRUE END as shared,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "read", "all") + ` END as can_read,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "read-free-busy", "read", "all") + ` END as can_read_free_busy,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "write", "all") + ` END as can_write,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "write-content", "write", "all") + ` END as can_write_content,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "write-properties", "write", "all") + ` END as can_write_properties,
		CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "bind", "write", "all") + ` END as can_bind,
		CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "unbind", "write", "all") + ` END as can_unbind
FROM calendars c
JOIN users u ON u.id = c.user_id
WHERE c.user_id = $1
   OR (
       c.user_id <> $1
       AND (` + calendarACLAnyAccessExpr("$1") + `
            OR ` + calendarObjectACLAnyAccessExpr("$1") + `)
   )
ORDER BY shared, name
`

	referenceListRecentEventsQuery = `
SELECT e.id, e.calendar_id, e.uid, e.resource_name, e.raw_ical, e.etag, e.summary, e.description, e.location, e.dtstart, e.dtend, e.all_day, e.last_modified
FROM events e
JOIN calendars c ON c.id = e.calendar_id
WHERE c.user_id = $1
   OR (
       c.user_id <> $1
       AND ` + calendarEventACLAllowsWithCollectionFallbackExpr("$1", "read", "all") + `
   )
ORDER BY e.last_modified DESC
LIMIT $2
`

	referenceListAccessibleAddressBooksQuery = `
SELECT b.id, b.user_id, b.name, b.display_name, b.display_name_lang, b.description, b.description_lang, b.ctag, b.created_at, b.updated_at
FROM address_books b
WHERE b.user_id=$1
   OR (
       b.user_id<>$1
       AND (
           ` + addressBookACLBooleanExpr("$1", "read", "all") + `
           OR EXISTS (
               SELECT 1
               FROM acl_entries g0
               JOIN contacts c ON c.address_book_id=b.id AND c.object_acl_path=g0.resource_path
               WHERE g0.principal_href IN ` + aclPrincipalListExpr("$1") + `
                 AND g0.is_grant=TRUE
                 AND g0.privilege IN ('read', 'all')
                 AND ` + contactACLBooleanExpr("$1", "read", "all") + `
           )
       )
   )
ORDER BY (b.user_id<>$1), COALESCE(b.display_name, b.name)`
)

// TestPostgres_AccessibleListingsMatchTheReferenceForEveryUser compares the
// listings with the reference queries on a seeded multi-tenant fixture holding
// every way an entry can grant, refuse or miss a collection or a member.
func TestPostgres_AccessibleListingsMatchTheReferenceForEveryUser(t *testing.T) {
	pool := newPostgresPool(t)
	s := New(pool)
	fixture := seedAccessibleListingFixture(t, pool)

	for _, userID := range fixture.users {
		t.Run(fmt.Sprintf("user %d", fixture.userIndex[userID]), func(t *testing.T) {
			compareAccessibleCalendarRows(t, pool, userID)
			compareAccessibleCalendars(t, s, pool, userID)
			compareAccessibleAddressBooks(t, s, pool, userID)
			compareRecentEvents(t, s, pool, userID)
		})
	}
}

// Every column of the listing's own statement, the privilege flags before
// Normalized folds can_write, matches the reference.
func compareAccessibleCalendarRows(t *testing.T, pool *sql.DB, userID int64) {
	t.Helper()
	want := queryRowStrings(t, pool, referenceListAccessibleCalendarsQuery, userID)
	got := queryRowStrings(t, pool, listAccessibleCalendarsQuery, userID)
	// ORDER BY shared, name: columns 14 and 2.
	assertEqualModuloTies(t, "calendar rows", got, want, func(row []string) string { return row[14] + "\x00" + row[2] })
}

func compareAccessibleCalendars(t *testing.T, s *Store, pool *sql.DB, userID int64) {
	t.Helper()
	got, err := s.Calendars.ListAccessible(context.Background(), userID)
	if err != nil {
		t.Fatalf("ListAccessible() error = %v", err)
	}
	rows, err := pool.Query(referenceListAccessibleCalendarsQuery, userID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var want []string
	for rows.Next() {
		var c CalendarAccess
		var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
		var components []byte
		if err := rows.Scan(
			&c.ID, &c.UserID, &c.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &c.CTag, &c.CreatedAt, &c.UpdatedAt, &c.OwnerEmail, &c.Shared,
			&c.Privileges.Read, &c.Privileges.ReadFreeBusy, &c.Privileges.Write, &c.Privileges.WriteContent, &c.Privileges.WriteProperties, &c.Privileges.Bind, &c.Privileges.Unbind,
		); err != nil {
			t.Fatal(err)
		}
		c.NameLang = nullableString(nameLang)
		c.Slug, c.Description, c.DescriptionLang, c.Timezone, c.Color = nullableString(slug), nullableString(description), nullableString(descriptionLang), nullableString(timezone), nullableString(color)
		c.PrivilegesResolved = true
		c.Privileges = c.Privileges.Normalized()
		c.Editor = c.Privileges.AllowsEventEditing()
		want = append(want, calendarAccessString(c, string(components)))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	gotStrings := make([]string, 0, len(got))
	for _, c := range got {
		components := ""
		if c.SupportedComponents != nil {
			components = "{" + strings.Join(c.SupportedComponents, ",") + "}"
		}
		gotStrings = append(gotStrings, calendarAccessString(c, components))
	}
	assertEqualModuloTies(t, "ListAccessible()", splitRows(gotStrings), splitRows(want), func(row []string) string { return row[0] })
}

// calendarAccessString leads with the listing's sort key so ties group on it.
func calendarAccessString(c CalendarAccess, components string) string {
	return fmt.Sprintf("%t\x00%s|id=%d user=%d namelang=%s slug=%s desc=%s lang=%s tz=%s color=%s components=%s ctag=%d created=%s updated=%s owner=%s editor=%t resolved=%t privileges=%+v",
		c.Shared, c.Name, c.ID, c.UserID, stringPointer(c.NameLang), stringPointer(c.Slug), stringPointer(c.Description), stringPointer(c.DescriptionLang), stringPointer(c.Timezone), stringPointer(c.Color),
		components, c.CTag, c.CreatedAt.UTC().Format(time.RFC3339Nano), c.UpdatedAt.UTC().Format(time.RFC3339Nano), c.OwnerEmail, c.Editor, c.PrivilegesResolved, c.Privileges)
}

func compareAccessibleAddressBooks(t *testing.T, s *Store, pool *sql.DB, userID int64) {
	t.Helper()
	got, err := s.AddressBooks.ListAccessible(context.Background(), userID)
	if err != nil {
		t.Fatalf("AddressBooks.ListAccessible() error = %v", err)
	}
	rows, err := pool.Query(referenceListAccessibleAddressBooksQuery, userID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var want []string
	for rows.Next() {
		book, err := scanAddressBook(rows.Scan)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, addressBookString(book, userID))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	gotStrings := make([]string, 0, len(got))
	for _, book := range got {
		gotStrings = append(gotStrings, addressBookString(book, userID))
	}
	assertEqualModuloTies(t, "AddressBooks.ListAccessible()", splitRows(gotStrings), splitRows(want), func(row []string) string { return row[0] })
}

func addressBookString(book AddressBook, userID int64) string {
	sortName := book.Name
	if book.DisplayName != nil {
		sortName = *book.DisplayName
	}
	return fmt.Sprintf("%t\x00%s|id=%d user=%d name=%s display=%s desc=%s ctag=%d created=%s updated=%s",
		book.UserID != userID, sortName, book.ID, book.UserID, book.Name, stringPointer(book.DisplayName), stringPointer(book.Description),
		book.CTag, book.CreatedAt.UTC().Format(time.RFC3339Nano), book.UpdatedAt.UTC().Format(time.RFC3339Nano))
}

// The reference orders by last_modified alone, so which of several events
// modified at the boundary instant make its limit is the plan's choice. The
// listing breaks those ties by id, newest first: it must return the
// reference's whole result in that order cut at the limit, and agree with the
// reference cut at the limit on every row above the boundary instant.
func compareRecentEvents(t *testing.T, s *Store, pool *sql.DB, userID int64) {
	t.Helper()
	all := queryEvents(t, pool, referenceListRecentEventsQuery, userID, 1<<30)
	slices.SortStableFunc(all, func(a, b Event) int {
		if c := b.LastModified.Compare(a.LastModified); c != 0 {
			return c
		}
		return compareInt64(b.ID, a.ID)
	})
	for _, limit := range []int{0, 1, 2, 3, 5, 8, 13, 25, len(all), len(all) + 5} {
		got, err := s.Events.ListRecentByUser(context.Background(), userID, limit)
		if err != nil {
			t.Fatalf("ListRecentByUser(%d) error = %v", limit, err)
		}
		want := all[:min(limit, len(all))]
		if !slices.Equal(eventStrings(got), eventStrings(want)) {
			t.Fatalf("ListRecentByUser(%d) =\n%s\nwant\n%s", limit, strings.Join(eventStrings(got), "\n"), strings.Join(eventStrings(want), "\n"))
		}
		reference := queryEvents(t, pool, referenceListRecentEventsQuery, userID, limit)
		if len(reference) != len(want) {
			t.Fatalf("reference LIMIT %d returned %d events, want %d", limit, len(reference), len(want))
		}
		if len(want) == 0 {
			continue
		}
		boundary := want[len(want)-1].LastModified
		above := func(events []Event) []string {
			var kept []Event
			for _, ev := range events {
				if ev.LastModified.After(boundary) {
					kept = append(kept, ev)
				}
			}
			keys := eventStrings(kept)
			slices.Sort(keys)
			return keys
		}
		for i := range reference {
			if !reference[i].LastModified.Equal(want[i].LastModified) {
				t.Fatalf("reference LIMIT %d modification times differ at %d: %s, want %s", limit, i, reference[i].LastModified, want[i].LastModified)
			}
		}
		if !slices.Equal(above(reference), above(want)) {
			t.Fatalf("reference LIMIT %d rows above the boundary =\n%s\nwant\n%s", limit, strings.Join(above(reference), "\n"), strings.Join(above(want), "\n"))
		}
	}
}

func compareInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func queryEvents(t *testing.T, pool *sql.DB, query string, userID int64, limit int) []Event {
	t.Helper()
	rows, err := pool.Query(query, userID, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		ev, err := scanEvent(rows.Scan)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return events
}

func eventStrings(events []Event) []string {
	out := make([]string, 0, len(events))
	for _, ev := range events {
		out = append(out, fmt.Sprintf("id=%d calendar=%d uid=%s name=%s etag=%s summary=%s description=%s location=%s start=%s end=%s allday=%t modified=%s ical=%q",
			ev.ID, ev.CalendarID, ev.UID, ev.ResourceName, ev.ETag, stringPointer(ev.Summary), stringPointer(ev.Description), stringPointer(ev.Location),
			timePointer(ev.DTStart), timePointer(ev.DTEnd), ev.AllDay, ev.LastModified.UTC().Format(time.RFC3339Nano), ev.RawICAL))
	}
	return out
}

func stringPointer(value *string) string {
	if value == nil {
		return "<nil>"
	}
	return *value
}

func timePointer(value *time.Time) string {
	if value == nil {
		return "<nil>"
	}
	return value.UTC().Format(time.RFC3339Nano)
}

// splitRows makes each "key\x00rest" string a row whose first column is key.
func splitRows(rows []string) [][]string {
	out := make([][]string, 0, len(rows))
	for _, row := range rows {
		key, _, _ := strings.Cut(row, "|")
		out = append(out, []string{key, row})
	}
	return out
}

func queryRowStrings(t *testing.T, pool *sql.DB, query string, args ...any) [][]string {
	t.Helper()
	rows, err := pool.Query(query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		row := make([]string, len(columns))
		for i, value := range values {
			row[i] = "<null>"
			if value.Valid {
				row[i] = value.String
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// assertEqualModuloTies holds when got and want list the same sort keys in the
// same order and the same rows under each run of equal keys, in any order: an
// ORDER BY leaves rows with equal keys in an order of the plan's choosing.
func assertEqualModuloTies(t *testing.T, what string, got, want [][]string, key func([]string) string) {
	t.Helper()
	group := func(rows [][]string) (keys []string, members [][]string) {
		for _, row := range rows {
			k := key(row)
			if len(keys) == 0 || keys[len(keys)-1] != k {
				keys = append(keys, k)
				members = append(members, nil)
			}
			members[len(members)-1] = append(members[len(members)-1], strings.Join(row, " | "))
		}
		for _, m := range members {
			slices.Sort(m)
		}
		return keys, members
	}
	gotKeys, gotMembers := group(got)
	wantKeys, wantMembers := group(want)
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("%s sort keys = %q, want %q", what, gotKeys, wantKeys)
	}
	for i := range gotMembers {
		if !slices.Equal(gotMembers[i], wantMembers[i]) {
			t.Fatalf("%s rows under %q =\n%s\nwant\n%s", what, gotKeys[i], strings.Join(gotMembers[i], "\n"), strings.Join(wantMembers[i], "\n"))
		}
	}
}

type accessListingFixture struct {
	t         *testing.T
	pool      *sql.DB
	rng       *rand.Rand
	users     []int64
	userIndex map[int64]int
	base      time.Time
	seq       int
	calendars []int64
	events    map[int64][]string
	books     []int64
	contacts  map[int64][]string
}

func (f *accessListingFixture) next() int {
	f.seq++
	return f.seq
}

func (f *accessListingFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(query, args...); err != nil {
		f.t.Fatalf("%v\n%s", err, query)
	}
}

func (f *accessListingFixture) addUser() int64 {
	f.t.Helper()
	n := f.next()
	var id int64
	if err := f.pool.QueryRow(`INSERT INTO users (oauth_subject, primary_email) VALUES ($1, $2) RETURNING id`,
		fmt.Sprintf("listing-%d", n), fmt.Sprintf("listing-%d@example.test", n)).Scan(&id); err != nil {
		f.t.Fatal(err)
	}
	f.userIndex[id] = len(f.users)
	f.users = append(f.users, id)
	return id
}

// Names repeat across and within users so the listings' ORDER BY name ties.
var accessListingCalendarNames = []string{"Calendar", "Personal", "Work", "Shared"}

func (f *accessListingFixture) addCalendar(owner int64, name string) int64 {
	f.t.Helper()
	var slug any
	if f.rng.IntN(2) == 0 {
		slug = fmt.Sprintf("cal-%d", f.next())
	}
	var id int64
	if err := f.pool.QueryRow(`INSERT INTO calendars (user_id, name, slug, color) VALUES ($1, $2, $3, $4) RETURNING id`,
		owner, name, slug, fmt.Sprintf("#%06x", f.rng.IntN(1<<24))).Scan(&id); err != nil {
		f.t.Fatal(err)
	}
	f.calendars = append(f.calendars, id)
	return id
}

// addEvent stores an event modified at one of a few instants, so events in
// one calendar and across calendars share modification times, and returns its
// object_acl_path. A calendar's first event may have an empty resource name,
// which stores the path under the UID.
func (f *accessListingFixture) addEvent(calendarID int64) string {
	f.t.Helper()
	n := f.next()
	uid := fmt.Sprintf("uid-%d", n)
	name := fmt.Sprintf("event-%d.ics", n)
	if len(f.events[calendarID]) == 0 && f.rng.IntN(3) == 0 {
		name = ""
	}
	modified := f.base.Add(time.Duration(f.rng.IntN(6)) * time.Minute)
	var path string
	if err := f.pool.QueryRow(`INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, last_modified) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING object_acl_path`,
		calendarID, uid, name, postgresCalendarObject(uid, uid), "etag-"+uid, "Summary "+uid, modified).Scan(&path); err != nil {
		f.t.Fatal(err)
	}
	f.events[calendarID] = append(f.events[calendarID], path)
	return path
}

func (f *accessListingFixture) addBook(owner int64) int64 {
	f.t.Helper()
	n := f.next()
	var displayName any
	if f.rng.IntN(3) > 0 {
		displayName = accessListingCalendarNames[f.rng.IntN(len(accessListingCalendarNames))]
	}
	var id int64
	if err := f.pool.QueryRow(`INSERT INTO address_books (user_id, name, display_name) VALUES ($1, $2, $3) RETURNING id`,
		owner, fmt.Sprintf("book-%d", n), displayName).Scan(&id); err != nil {
		f.t.Fatal(err)
	}
	f.books = append(f.books, id)
	return id
}

func (f *accessListingFixture) addContact(bookID int64) string {
	f.t.Helper()
	n := f.next()
	uid := fmt.Sprintf("contact-%d", n)
	name := uid + ".vcf"
	if len(f.contacts[bookID]) == 0 && f.rng.IntN(3) == 0 {
		name = ""
	}
	var path string
	if err := f.pool.QueryRow(`INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name) VALUES ($1, $2, $3, $4, $5, $6) RETURNING object_acl_path`,
		bookID, uid, name, "BEGIN:VCARD\r\nUID:"+uid+"\r\nEND:VCARD\r\n", "etag-"+uid, uid).Scan(&path); err != nil {
		f.t.Fatal(err)
	}
	f.contacts[bookID] = append(f.contacts[bookID], path)
	return path
}

func (f *accessListingFixture) entry(path, principal string, grant bool, privilege string, order int) {
	f.t.Helper()
	f.exec(`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order) VALUES ($1, $2, $3, $4, $5)`, path, principal, grant, privilege, order)
}

func calendarPath(id int64) string    { return fmt.Sprintf("/dav/calendars/%d", id) }
func addressBookPath(id int64) string { return fmt.Sprintf("/dav/addressbooks/%d", id) }

var accessListingPrivileges = []string{"read", "read-free-busy", "write", "write-content", "write-properties", "bind", "unbind", "all", "read-acl"}

func seedAccessibleListingFixture(t *testing.T, pool *sql.DB) *accessListingFixture {
	t.Helper()
	f := &accessListingFixture{
		t:         t,
		pool:      pool,
		rng:       rand.New(rand.NewPCG(6, 2026)),
		userIndex: map[int64]int{},
		base:      time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC),
		events:    map[int64][]string{},
		contacts:  map[int64][]string{},
	}
	// The stamp trigger would replace the chosen modification times.
	f.exec(`ALTER TABLE events DISABLE TRIGGER trg_events_touch_last_modified`)
	f.exec(`ALTER TABLE contacts DISABLE TRIGGER trg_contacts_touch_last_modified`)

	for range 9 {
		f.addUser()
	}
	for _, user := range f.users {
		for range f.rng.IntN(4) {
			calendarID := f.addCalendar(user, accessListingCalendarNames[f.rng.IntN(len(accessListingCalendarNames))])
			for range f.rng.IntN(6) {
				f.addEvent(calendarID)
			}
		}
		for range f.rng.IntN(3) {
			bookID := f.addBook(user)
			for range f.rng.IntN(4) {
				f.addContact(bookID)
			}
		}
	}

	owner, bystander := f.users[1], f.users[2]
	f.seedSharingScenarios(owner, bystander, fmt.Sprintf("/dav/principals/%d/", f.users[0]))
	f.seedSharingScenarios(owner, bystander, fmt.Sprintf("/dav/principals/%d", f.users[3]))
	f.seedRandomEntries()
	return f
}

// seedSharingScenarios shares owner's collections with the principal href
// every way the listings distinguish.
func (f *accessListingFixture) seedSharingScenarios(owner, bystander int64, sharee string) {
	f.t.Helper()
	calendarWithEvents := func(name string, events int) (int64, []string) {
		id := f.addCalendar(owner, name)
		var paths []string
		for range events {
			paths = append(paths, f.addEvent(id))
		}
		return id, paths
	}

	granted, _ := calendarWithEvents("Personal", 4)
	f.entry(calendarPath(granted), sharee, true, "read", 0)

	denyFirst, _ := calendarWithEvents("Work", 3)
	f.entry(calendarPath(denyFirst), sharee, false, "read", 0)
	f.entry(calendarPath(denyFirst), sharee, true, "read", 1)

	grantFirst, _ := calendarWithEvents("Work", 3)
	f.entry(calendarPath(grantFirst), sharee, true, "read", 0)
	f.entry(calendarPath(grantFirst), sharee, false, "read", 1)

	// Equal ace_order: the older entry, the deny, decides.
	sameOrder, _ := calendarWithEvents("Shared", 2)
	f.entry(calendarPath(sameOrder), sharee, false, "write", 0)
	f.entry(calendarPath(sameOrder), sharee, true, "write", 0)

	for _, privilege := range accessListingPrivileges {
		id, _ := calendarWithEvents("Privilege "+privilege, 2)
		f.entry(calendarPath(id), sharee, true, privilege, 0)
	}

	everyone, _ := calendarWithEvents("Calendar", 3)
	f.entry(calendarPath(everyone), "DAV:all", true, "read", 0)
	authenticated, _ := calendarWithEvents("Calendar", 2)
	f.entry(calendarPath(authenticated), "DAV:authenticated", true, "write", 0)

	_, objectOnlyEvents := calendarWithEvents("Shared", 5)
	f.entry(objectOnlyEvents[1], sharee, true, "read", 0)
	f.entry(objectOnlyEvents[3], sharee, true, "write-content", 0)

	objectDenied, objectDeniedEvents := calendarWithEvents("Shared", 4)
	f.entry(calendarPath(objectDenied), sharee, true, "read", 0)
	f.entry(objectDeniedEvents[0], sharee, false, "read", 0)
	f.entry(objectDeniedEvents[2], sharee, false, "all", 0)

	objectGranted, objectGrantedEvents := calendarWithEvents("Personal", 4)
	f.entry(calendarPath(objectGranted), sharee, false, "read", 0)
	f.entry(objectGrantedEvents[1], sharee, true, "read", 0)

	othersOnly, othersOnlyEvents := calendarWithEvents("Personal", 3)
	bystanderHref := fmt.Sprintf("/dav/principals/%d/", bystander)
	f.entry(calendarPath(othersOnly), bystanderHref, true, "read", 0)
	f.entry(othersOnlyEvents[0], bystanderHref, true, "read", 0)

	empty, _ := calendarWithEvents("Work", 0)
	f.entry(calendarPath(empty), sharee, true, "read", 0)

	// Entries at paths that are no calendar's must neither list one nor fail.
	for _, path := range []string{
		"/dav/calendars/abc",
		"/dav/calendars/0" + fmt.Sprint(granted),
		"/dav/calendars/99999999999999999999",
		"/dav/calendars/9223372036854775807",
		"/dav/calendars/-9223372036854775808",
		"/dav/calendars/-1",
		calendarPath(othersOnly) + "/",
		calendarPath(othersOnly) + "/missing.ics",
		"/dav/addressbooks/xyz",
		"/dav/addressbooks/99999999999999999999",
	} {
		f.entry(path, sharee, true, "read", 0)
	}

	bookWithContacts := func(contacts int) (int64, []string) {
		id := f.addBook(owner)
		var paths []string
		for range contacts {
			paths = append(paths, f.addContact(id))
		}
		return id, paths
	}
	sharedBook, _ := bookWithContacts(2)
	f.entry(addressBookPath(sharedBook), sharee, true, "read", 0)
	deniedBook, _ := bookWithContacts(2)
	f.entry(addressBookPath(deniedBook), sharee, false, "all", 0)
	f.entry(addressBookPath(deniedBook), sharee, true, "read", 1)
	writeOnlyBook, _ := bookWithContacts(1)
	f.entry(addressBookPath(writeOnlyBook), sharee, true, "write", 0)
	_, contactOnly := bookWithContacts(3)
	f.entry(contactOnly[2], sharee, true, "read", 0)
	contactDeniedBook, contactDenied := bookWithContacts(2)
	f.entry(addressBookPath(contactDeniedBook), sharee, true, "read", 0)
	f.entry(contactDenied[0], sharee, false, "read", 0)
	_, contactRefused := bookWithContacts(2)
	f.entry(contactRefused[0], sharee, false, "read", 0)
	f.entry(contactRefused[0], sharee, true, "read", 1)
	othersBook, othersContacts := bookWithContacts(1)
	f.entry(addressBookPath(othersBook), bystanderHref, true, "read", 0)
	f.entry(othersContacts[0], bystanderHref, true, "all", 0)
	everyoneBook, _ := bookWithContacts(0)
	f.entry(addressBookPath(everyoneBook), "DAV:authenticated", true, "all", 0)
}

// seedRandomEntries gives a random half of the collections a few entries for
// random principals, at the collection or at one of its members.
func (f *accessListingFixture) seedRandomEntries() {
	f.t.Helper()
	principal := func() string {
		switch n := f.rng.IntN(len(f.users) + 3); {
		case n < len(f.users) && f.rng.IntN(2) == 0:
			return fmt.Sprintf("/dav/principals/%d/", f.users[n])
		case n < len(f.users):
			return fmt.Sprintf("/dav/principals/%d", f.users[n])
		case n == len(f.users):
			return "DAV:all"
		case n == len(f.users)+1:
			return "DAV:authenticated"
		}
		return "DAV:unauthenticated"
	}
	randomEntries := func(collection string, members []string) {
		if f.rng.IntN(2) == 0 {
			return
		}
		for range 1 + f.rng.IntN(4) {
			path := collection
			if len(members) > 0 && f.rng.IntN(2) == 0 {
				path = members[f.rng.IntN(len(members))]
			}
			f.entry(path, principal(), f.rng.IntN(10) < 7, accessListingPrivileges[f.rng.IntN(len(accessListingPrivileges))], f.rng.IntN(3))
		}
	}
	for _, id := range f.calendars {
		randomEntries(calendarPath(id), f.events[id])
	}
	for _, id := range f.books {
		randomEntries(addressBookPath(id), f.contacts[id])
	}
}
