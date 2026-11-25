package dav

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
)

// utf8PostgresCalendarServer is a server over a fresh PostgreSQL schema holding
// one calendar of one user.
func utf8PostgresCalendarServer(t *testing.T) (*DavServer, *store.Store, *store.User, *store.Calendar) {
	t.Helper()
	database := newDAVPostgresStore(t)
	user, err := database.Users.UpsertOAuthUser(t.Context(), "utf8-put", "utf8-put@example.test", "UTF-8 PUT", "Test")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	calendar, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "UTF-8"})
	if err != nil {
		t.Fatalf("create calendar: %v", err)
	}
	return NewDavServer(Options{Store: database}), database, user, calendar
}

// RFC 5545 §3.1.4 and RFC 4791 §5.3.2.1: octets PostgreSQL cannot store as
// text are refused as invalid calendar data before the store sees them, not
// answered with a server error.
func TestPostgres_CalendarPutRefusesOctetsThatAreNotUTF8(t *testing.T) {
	h, database, user, calendar := utf8PostgresCalendarServer(t)
	for name, summary := range map[string]string{"Latin-1 octet": "Ren\xe9", "NUL": "a\x00b"} {
		t.Run(name, func(t *testing.T) {
			body := buildCalendarObject(buildVEvent("bad-octets", "SUMMARY:"+summary))
			rr := serveCalendarRequest(t.Context(), user, h, http.MethodPut,
				fmt.Sprintf("/dav/calendars/%d/bad-octets.ics", calendar.ID), body)
			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
			if stored, err := database.Events.GetByUID(t.Context(), calendar.ID, "bad-octets"); err != nil || stored != nil {
				t.Fatalf("refused object was stored (%v, %v)", stored, err)
			}
		})
	}
}

// RFC 5545 §3.1: a fold between the two octets of é unfolds to "café", so the
// object is stored with the fold moved off the character so its octets are UTF-8,
// and its summary column and a CALDAV:text-match read "café au lait".
func TestPostgres_CalendarPutStoresALineFoldedInsideACharacter(t *testing.T) {
	h, database, user, calendar := utf8PostgresCalendarServer(t)
	body := buildCalendarObject(buildVEvent("split-fold", "SUMMARY:caf\xc3\r\n \xa9 au lait"))
	rr := serveCalendarRequest(t.Context(), user, h, http.MethodPut,
		fmt.Sprintf("/dav/calendars/%d/split-fold.ics", calendar.ID), body)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT = %d, want 201; body: %s", rr.Code, rr.Body.String())
	}
	if etag := rr.Header().Get("ETag"); etag != "" {
		t.Errorf("PUT returned ETag %s for an object it refolded", etag)
	}
	stored, err := database.Events.GetByUID(t.Context(), calendar.ID, "split-fold")
	if err != nil || stored == nil {
		t.Fatalf("load stored object: %v, %v", stored, err)
	}
	if !utf8.ValidString(stored.RawICAL) || !strings.Contains(stored.RawICAL, "SUMMARY:caf\r\n é au lait\r\n") {
		t.Errorf("stored body = %q", stored.RawICAL)
	}
	if stored.Summary == nil || *stored.Summary != "café au lait" {
		t.Errorf("stored summary = %v, want %q", stored.Summary, "café au lait")
	}

	req := newDAVRequest("REPORT", fmt.Sprintf("/dav/calendars/%d/", calendar.ID),
		strings.NewReader(calendarFilterBody(textMatchFilter("SUMMARY", "café"))), map[string]string{"Depth": "1"})
	report := serveDirect(h.ServeHTTP, user, req)
	if report.Code != http.StatusMultiStatus {
		t.Fatalf("calendar-query = %d, want 207; body: %s", report.Code, report.Body.String())
	}
	var hrefs []string
	for _, response := range decodeMultistatus(t, report).Responses {
		hrefs = append(hrefs, response.Hrefs...)
	}
	if want := fmt.Sprintf("/dav/calendars/%d/split-fold.ics", calendar.ID); !slices.Contains(hrefs, want) {
		t.Errorf(`text-match "café" matched %v, want %s`, hrefs, want)
	}
}
