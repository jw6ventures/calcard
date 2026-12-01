package dav

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Rows written before resource names were stored have an empty
// resource_name and are served, listed and authorized under their UID
// (eventResourceName, contactResourceName). A REPORT reads a member's body by
// the row id its metadata read returned, so such a row's body is found like
// any other: a free-busy report publishes its busy time (RFC 4791 §7.10), and
// the calendar-query, calendar-multiget and addressbook-query reports that
// send its data answer it, rather than failing for a member whose body a
// lookup by stored name could never find.
func TestPostgres_ReportsReadTheBodiesOfRowsWithoutAStoredName(t *testing.T) {
	var pool *sql.DB
	database := openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
		var err error
		pool, err = sql.Open("postgres", dsn)
		return pool, err
	})
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "legacy-owner", "legacy-owner@example.test", "Legacy", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Legacy"})
	if err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Legacy"})
	if err != nil {
		t.Fatal(err)
	}
	for _, uid := range []string{"current", "legacy"} {
		start := map[string]string{"current": "20240101T090000Z", "legacy": "20240101T140000Z"}[uid]
		end := map[string]string{"current": "20240101T100000Z", "legacy": "20240101T150000Z"}[uid]
		raw := buildCalendarObject(buildVEvent(uid, "DTSTART:"+start, "DTEND:"+end, "SUMMARY:"+uid+"-summary"))
		if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: uid, ResourceName: uid, RawICAL: raw, ETag: uid + "-etag"}); err != nil {
			t.Fatal(err)
		}
		card := buildVCard("3.0", "UID:"+uid, "FN:"+uid+"-card", "N:"+uid+";;;;")
		if _, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: uid, ResourceName: uid, RawVCard: card, ETag: uid + "-etag"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"events", "contacts"} {
		if _, err := pool.ExecContext(ctx, `UPDATE `+table+` SET resource_name = '' WHERE uid = 'legacy'`); err != nil {
			t.Fatal(err)
		}
	}
	h := NewDavServer(Options{Store: database})
	calendarPath := calendarCollectionResourcePath(cal.ID)
	bookPath := collectionResourcePath(addressBookPrefix, book.ID)
	report := func(target, depth, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest("REPORT", target, strings.NewReader(body))
		req.Header.Set("Depth", depth)
		req = req.WithContext(auth.WithUser(req.Context(), owner))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	t.Run("free-busy-query", func(t *testing.T) {
		rr := report(calendarPath+"/", "1", `<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav"><C:time-range start="20240101T000000Z" end="20240102T000000Z"/></C:free-busy-query>`)
		if rr.Code != http.StatusOK {
			t.Fatalf("free-busy = %d, want 200: %s", rr.Code, rr.Body.String())
		}
		for _, period := range []string{"20240101T090000Z/20240101T100000Z", "20240101T140000Z/20240101T150000Z"} {
			if !strings.Contains(rr.Body.String(), period) {
				t.Fatalf("free-busy lacks the busy period %s: %s", period, rr.Body.String())
			}
		}
	})

	// A legacy row is reached only through reads of its whole collection: no
	// stored name answers its href, so a multiget for it is a 404 whatever its
	// body read does.
	calendarData := map[string]struct{ depth, body string }{
		"calendar-query":  {"1", `<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/><C:calendar-data/></D:prop><C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter></C:calendar-query>`},
		"sync-collection": {"0", `<D:sync-collection xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:sync-token/><D:sync-level>1</D:sync-level><D:prop><D:getetag/><C:calendar-data/></D:prop></D:sync-collection>`},
	}
	for name, tc := range calendarData {
		t.Run(name, func(t *testing.T) {
			rr := report(calendarPath+"/", tc.depth, tc.body)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("%s = %d, want 207: %s", name, rr.Code, rr.Body.String())
			}
			if legacy := davResponseForHref(t, rr.Body.String(), calendarPath+"/legacy.ics"); !strings.Contains(legacy, "legacy-summary") {
				t.Fatalf("%s response for the legacy event lacks its data: %s", name, legacy)
			}
		})
	}

	t.Run("addressbook-query", func(t *testing.T) {
		rr := report(bookPath+"/", "1", `<A:addressbook-query xmlns:A="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:"><D:prop><D:getetag/><A:address-data/></D:prop><A:filter/></A:addressbook-query>`)
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("addressbook-query = %d, want 207: %s", rr.Code, rr.Body.String())
		}
		if legacy := davResponseForHref(t, rr.Body.String(), bookPath+"/legacy.vcf"); !strings.Contains(legacy, "legacy-card") {
			t.Fatalf("addressbook-query response for the legacy card lacks its data: %s", legacy)
		}
	})
}
