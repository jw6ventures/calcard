package dav

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Sections 7.4 and 9.9: time-range filtering.
func TestRFC4791_TimeRangeFilteringAccuracy(t *testing.T) {
	tests := []struct {
		name        string
		eventStart  time.Time
		eventEnd    time.Time
		rangeStart  string
		rangeEnd    string
		shouldMatch bool
	}{
		{
			name:        "event within range",
			eventStart:  time.Date(2024, 6, 15, 10, 0, 0, 0, time.UTC),
			eventEnd:    time.Date(2024, 6, 15, 11, 0, 0, 0, time.UTC),
			rangeStart:  "20240601T000000Z",
			rangeEnd:    "20240630T235959Z",
			shouldMatch: true,
		},
		{
			name:        "event starts before range ends in range",
			eventStart:  time.Date(2024, 5, 31, 23, 0, 0, 0, time.UTC),
			eventEnd:    time.Date(2024, 6, 1, 1, 0, 0, 0, time.UTC),
			rangeStart:  "20240601T000000Z",
			rangeEnd:    "20240630T235959Z",
			shouldMatch: true,
		},
		{
			name:        "event completely before range",
			eventStart:  time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC),
			eventEnd:    time.Date(2024, 5, 1, 11, 0, 0, 0, time.UTC),
			rangeStart:  "20240601T000000Z",
			rangeEnd:    "20240630T235959Z",
			shouldMatch: false,
		},
		{
			name:        "event completely after range",
			eventStart:  time.Date(2024, 7, 1, 10, 0, 0, 0, time.UTC),
			eventEnd:    time.Date(2024, 7, 1, 11, 0, 0, 0, time.UTC),
			rangeStart:  "20240601T000000Z",
			rangeEnd:    "20240630T235959Z",
			shouldMatch: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
				},
			}
			// The time-range test reads the component the filter names, so the
			// stored octets carry the schedule rather than the denormalized
			// dtstart/dtend columns the query plan narrows on.
			raw := fmt.Sprintf("BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test\r\nDTSTART:%s\r\nDTEND:%s\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				tt.eventStart.Format("20060102T150405Z"), tt.eventEnd.Format("20060102T150405Z"))
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"1:test": {
						CalendarID: 1,
						UID:        "test",
						RawICAL:    raw,
						ETag:       "e",
						DTStart:    &tt.eventStart,
						DTEnd:      &tt.eventEnd,
					},
				},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
			user := &store.User{ID: 1}

			body := fmt.Sprintf(`<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:time-range start="%s" end="%s"/>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`, tt.rangeStart, tt.rangeEnd)

			req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
			req.Header.Set("Depth", "1")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			ms := decodeMultistatus(t, rr)
			if tt.shouldMatch {
				ms.assertHrefs(t, "/dav/calendars/1/test.ics")
			} else {
				ms.assertHrefs(t)
			}
		})
	}
}

// Sections 7.4 and 9.9: time-range filtering with recurring events.
func TestRFC4791_TimeRangeFilteringWithRecurringEvents(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:recurring": {
				CalendarID: 1,
				UID:        "recurring",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:recurring\r\nDTSTART:20240601T100000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	body := `<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:time-range start="20240615T000000Z" end="20240622T235959Z"/>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/1/recurring.ics")
}
