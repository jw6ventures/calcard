package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// todoTimeRangeFilter is a CALDAV:filter selecting VTODOs overlapping
// [start, end).
func todoTimeRangeFilter(start, end string) string {
	return `<C:comp-filter name="VCALENDAR"><C:comp-filter name="VTODO"><C:time-range start="` + start +
		`" end="` + end + `"/></C:comp-filter></C:comp-filter>`
}

// RFC 10051 §11.1 drops RFC 5545's rule that a VTODO's DURATION needs a
// DTSTART, so a task may carry only a DURATION. With neither DTSTART nor DUE
// it is placed by RFC 4791 §9.9's last row, which every time range matches.
func TestTodoWithOnlyADurationIsStoredVerbatim(t *testing.T) {
	body := buildCalendarObject(buildVTodo("duration-only", "DURATION:PT1H", "SUMMARY:An hour of work"))
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "duration-only.ics", body)
	assertStoredVerbatim(t, rr, repo, "duration-only", body)
	want := []string{"/dav/calendars/1/duration-only.ics"}
	if got := calendarQueryMatches(t, h, todoTimeRangeFilter("20300101T000000Z", "20300102T000000Z")); !slices.Equal(got, want) {
		t.Errorf("time-range matched %v, want %v", got, want)
	}
}

// RFC 5545 does not require a VTODO to carry DTSTART, and task applications in
// the tasks.org and OpenTasks line write recurring tasks anchored on DUE alone,
// ending by COUNT or by UNTIL. Both are stored as sent, and recur from the DUE.
func TestRecurringTodoWithoutDTSTARTIsStoredWhateverEndsIt(t *testing.T) {
	for _, rule := range []string{"RRULE:FREQ=WEEKLY;COUNT=3", "RRULE:FREQ=WEEKLY;UNTIL=20260301T000000Z"} {
		t.Run(rule, func(t *testing.T) {
			body := buildCalendarObject(buildVTodo("due-series", "DUE:20260105T170000Z", rule))
			h, repo := writableCalendarServer()
			rr := mustPutCalendarObject(t, h, "due-series.ics", body)
			assertStoredVerbatim(t, rr, repo, "due-series", body)

			// Each occurrence falls due a week after the last, and none
			// falls due between them or once the rule has ended.
			for day, want := range map[string]bool{"05": true, "06": false, "12": true, "19": true} {
				assertDueSeriesMatches(t, h, todoTimeRangeFilter("202601"+day+"T000000Z", "202601"+day+"T235959Z"), want)
			}
			assertDueSeriesMatches(t, h, todoTimeRangeFilter("20260302T000000Z", "20260401T000000Z"), false)

			want := []string{
				"RECURRENCE-ID:20260112T170000Z DUE:20260112T170000Z",
				"RECURRENCE-ID:20260119T170000Z DUE:20260119T170000Z",
			}
			if got := expandedTodoDates(t, body, "20260106T000000Z", "20260120T000000Z"); !slices.Equal(got, want) {
				t.Errorf("expanded to %v, want %v", got, want)
			}
		})
	}
}

// RFC 10051 §13: a server advertising no CALDAV:supported-task-mode-set
// claims no task-mode support, so it neither advertises the property nor
// judges TASK-MODE, which is stored as sent with the other RFC 10051
// properties.
func TestTaskModeIsStoredWithoutClaimingSupport(t *testing.T) {
	body := buildCalendarObject(buildVTodo("task-mode", "DUE:20260105T170000Z",
		"ESTIMATED-DURATION:PT1H", "TASK-MODE:CLIENT", "STATUS:PENDING"))
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "task-mode.ics", body)
	assertStoredVerbatim(t, rr, repo, "task-mode", body)

	ph, _, user := calendarPropertyServer(store.Calendar{})
	propfind := httptest.NewRecorder()
	ph.ServeHTTP(propfind, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-task-mode-set"))
	ms := decodeMultistatus(t, propfind)
	if len(ms.Responses) != 1 {
		t.Fatalf("PROPFIND answered %d responses, want 1", len(ms.Responses))
	}
	ms.Responses[0].assertPropStatus(t, calQN("supported-task-mode-set"), http.StatusNotFound)
}
