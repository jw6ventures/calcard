package dav

import (
	"database/sql"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// A VEVENT carrying no RRULE or RDATE beside an override of the same UID is
// matched at its own DTSTART by calendar-query and free-busy, which read each
// such component as standing for itself, whether the override names that
// DTSTART or names no instance at all. The bounds a PUT stores cover the
// master, so the SQL narrowing of a range on the master's date keeps the
// object for those reports to find, as it keeps it on the override's.
func TestPostgres_SingleEventWithAnOverrideIsReportedOnItsMastersDate(t *testing.T) {
	for name, recurrenceID := range map[string]string{
		"override naming the master's DTSTART": "20260310T100000Z",
		"orphan override":                      "20260315T100000Z",
	} {
		t.Run(name, func(t *testing.T) {
			var pool *sql.DB
			database := openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
				opened, err := sql.Open("postgres", dsn)
				pool = opened
				return opened, err
			})
			user, err := database.Users.UpsertOAuthUser(t.Context(), "reader", "reader@example.test", "Reader", "Test")
			if err != nil {
				t.Fatalf("create user: %v", err)
			}
			calendar, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Calendar"})
			if err != nil {
				t.Fatalf("create calendar: %v", err)
			}
			h := NewDavServer(Options{Store: database})
			collection := fmt.Sprintf("/dav/calendars/%d/", calendar.ID)
			raw := buildCalendarObject(
				buildComponent("VEVENT", "UID:single", "DTSTAMP:20260101T000000Z", "DTSTART:20260310T100000Z", "DTEND:20260310T110000Z"),
				buildComponent("VEVENT", "UID:single", "DTSTAMP:20260101T000000Z", "RECURRENCE-ID:"+recurrenceID,
					"DTSTART:20260130T100000Z", "DTEND:20260130T110000Z"))
			if rr := requestAsUser(h, user, http.MethodPut, collection+"single.ics", raw, nil); rr.Code != http.StatusCreated {
				t.Fatalf("PUT = %d: %s", rr.Code, rr.Body.String())
			}

			var start, until time.Time
			if err := pool.QueryRow(`SELECT recurrence_start, recurrence_until FROM events WHERE uid = 'single'`).Scan(&start, &until); err != nil {
				t.Fatalf("read stored bounds: %v", err)
			}
			if want := time.Date(2026, 1, 30, 10, 0, 0, 0, time.UTC); !start.Equal(want) {
				t.Errorf("recurrence_start = %s, want the override's start %s", start.UTC(), want)
			}
			if want := time.Date(2026, 3, 10, 11, 0, 0, 0, time.UTC); !until.Equal(want) {
				t.Errorf("recurrence_until = %s, want the master's end %s", until.UTC(), want)
			}

			for _, day := range []struct{ start, end, busy string }{
				{"20260310T000000Z", "20260311T000000Z", "FREEBUSY:20260310T100000Z/20260310T110000Z"},
				{"20260130T000000Z", "20260131T000000Z", "FREEBUSY:20260130T100000Z/20260130T110000Z"},
			} {
				rangeStart, _ := time.Parse("20060102T150405Z", day.start)
				rangeEnd, _ := time.Parse("20060102T150405Z", day.end)
				candidates, err := database.Events.ListForCalendarFiltered(t.Context(), calendar.ID, store.EventFilter{Start: &rangeStart, End: &rangeEnd})
				if err != nil {
					t.Fatalf("ListForCalendarFiltered: %v", err)
				}
				if len(candidates) != 1 {
					t.Errorf("candidates for [%s, %s) = %d, want the object", day.start, day.end, len(candidates))
				}
				depth := map[string]string{"Depth": "1"}
				rr := requestAsUser(h, user, "REPORT", collection, timeRangeQuery(day.start, day.end), depth)
				if rr.Code != http.StatusMultiStatus || !strings.Contains(rr.Body.String(), "single.ics") {
					t.Errorf("calendar-query [%s, %s) = %d without the object:\n%s", day.start, day.end, rr.Code, rr.Body.String())
				}
				rr = requestAsUser(h, user, "REPORT", collection, freeBusyQuery(day.start, day.end), depth)
				if rr.Code != http.StatusOK {
					t.Fatalf("free-busy = %d: %s", rr.Code, rr.Body.String())
				}
				if got := parsedFreeBusyLines(t, rr.Body.String()); strings.Join(got, " | ") != day.busy {
					t.Errorf("free-busy [%s, %s) = %v, want %s", day.start, day.end, got, day.busy)
				}
			}
		})
	}
}
