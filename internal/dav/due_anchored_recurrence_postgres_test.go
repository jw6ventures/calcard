package dav

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// A calendar-query over VTODOs judges every stored object, while the store's
// own listing, which the REST API reads, narrows by the recurrence columns. A
// task recurring from its DUE has to be found by both in every range one of
// its occurrences falls due in; the listing may keep more, being a superset.
func TestPostgres_DueAnchoredTasksMatchEveryOccurrence(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "due-series", "due-series@example.test", "Due", "Test")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	h := NewDavServer(Options{Store: database})

	tests := map[string]struct {
		lines []string
		match []string
		miss  []string
	}{
		"rrule": {
			[]string{"DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=60"},
			[]string{"20260601", "20260602", "20260615"},
			[]string{"20260531", "20260801"},
		},
		"rdate after the due": {
			[]string{"DUE:20260601T170000Z", "RDATE:20260615T170000Z"},
			[]string{"20260601", "20260615"},
			[]string{"20260602", "20260616"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			calendar, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: name})
			if err != nil {
				t.Fatalf("create calendar: %v", err)
			}
			put := putResource(h, user, objectPath(calendar.ID, "due-series"),
				buildCalendarObject(buildVTodo("due-series", tt.lines...)), nil)
			if put.Code != http.StatusCreated {
				t.Fatalf("PUT = %d, want 201: %s", put.Code, put.Body.String())
			}
			matches := func(day string) bool {
				rr := serveAsUser(t, h, user, "REPORT", collectionPath(calendar.ID),
					calendarFilterBody(todoTimeRangeFilter(day+"T000000Z", day+"T235959Z")), "1")
				var hrefs []string
				for _, response := range decodeMultistatus(t, rr).Responses {
					hrefs = append(hrefs, response.Hrefs...)
				}
				return slices.Contains(hrefs, objectPath(calendar.ID, "due-series"))
			}
			for _, day := range tt.match {
				if !matches(day) {
					t.Errorf("%s did not match, want the occurrence due that day", day)
				}
				start, err := time.Parse("20060102", day)
				if err != nil {
					t.Fatalf("parse %s: %v", day, err)
				}
				end := start.AddDate(0, 0, 1)
				listed, err := database.Events.ListForCalendarFiltered(ctx, calendar.ID, store.EventFilter{Start: &start, End: &end})
				if err != nil {
					t.Fatalf("list %s: %v", day, err)
				}
				if len(listed) != 1 {
					t.Errorf("the stored bounds listed %d objects on %s, want the task due that day", len(listed), day)
				}
			}
			for _, day := range tt.miss {
				if matches(day) {
					t.Errorf("%s matched, want no occurrence that day", day)
				}
			}
		})
	}
}
