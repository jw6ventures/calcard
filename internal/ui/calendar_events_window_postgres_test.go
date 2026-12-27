package ui

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/dav"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// rowCountingEventRepo counts the events the calendar listings hand the
// events.json handlers.
type rowCountingEventRepo struct {
	store.EventRepository
	rows int
}

func (r *rowCountingEventRepo) ListForCalendar(ctx context.Context, calendarID int64) ([]store.Event, error) {
	events, err := r.EventRepository.ListForCalendar(ctx, calendarID)
	r.rows += len(events)
	return events, err
}

func (r *rowCountingEventRepo) ListForCalendarFiltered(ctx context.Context, calendarID int64, f store.EventFilter) ([]store.Event, error) {
	events, err := r.EventRepository.ListForCalendarFiltered(ctx, calendarID, f)
	r.rows += len(events)
	return events, err
}

// wholeCalendarEventRepo answers every filtered listing with the whole
// calendar in ListForCalendar's order, which is what the handlers read before
// they narrowed the read to a window.
type wholeCalendarEventRepo struct {
	store.EventRepository
}

func (r wholeCalendarEventRepo) ListForCalendarFiltered(ctx context.Context, calendarID int64, _ store.EventFilter) ([]store.Event, error) {
	return r.EventRepository.ListForCalendar(ctx, calendarID)
}

// withEvents is database reading its events through events.
func withEvents(database *store.Store, events store.EventRepository) *store.Store {
	copied := *database
	copied.Events = events
	return &copied
}

// eventsJSONRequest is a GET of the events listing at target by user, for
// the calendar calendarID names, or for all calendars when it is zero.
func eventsJSONRequest(user *store.User, calendarID int64, query string) *http.Request {
	target := "/calendars/all/events.json?" + query
	if calendarID != 0 {
		target = fmt.Sprintf("/calendars/%d/events.json?%s", calendarID, query)
	}
	req := httptest.NewRequest(http.MethodGet, target, nil)
	ctx := auth.WithUser(req.Context(), user)
	if calendarID != 0 {
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("id", fmt.Sprint(calendarID))
		ctx = context.WithValue(ctx, chi.RouteCtxKey, rctx)
	}
	return req.WithContext(ctx)
}

// serveEventsJSON answers the events listing for calendarID (zero: all
// calendars) and query with a handler over database.
func serveEventsJSON(t testing.TB, database *store.Store, user *store.User, calendarID int64, query string) []byte {
	t.Helper()
	handler := NewHandler(&config.Config{}, database, nil, dav.ValidateCalendarObject, dav.EventInstances)
	w := httptest.NewRecorder()
	if calendarID == 0 {
		handler.GetAllCalendarEventsJSON(w, eventsJSONRequest(user, 0, query))
	} else {
		handler.GetCalendarEventsJSON(w, eventsJSONRequest(user, calendarID, query))
	}
	if w.Code != http.StatusOK {
		t.Fatalf("events JSON ?%s = %d %s", query, w.Code, w.Body.String())
	}
	return w.Body.Bytes()
}

// listedUIDs is the UIDs an events listing lists, in its order.
func listedUIDs(t testing.TB, body []byte) []string {
	t.Helper()
	var payload []map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode events JSON: %v", err)
	}
	uids := make([]string, 0, len(payload))
	for _, event := range payload {
		uids = append(uids, event["uid"].(string))
	}
	return uids
}

// windowCorpusQueries are the ranges the differential tests request: months,
// a week, a day, and ranges across a month's and a year's end.
var windowCorpusQueries = []string{
	"year=2026&month=3",
	"year=2026&month=1",
	"year=2025&month=12",
	"start=2026-03-29&end=2026-04-05",
	"start=2026-03-15&end=2026-03-16",
	"start=2026-02-27&end=2026-03-03",
	"start=2025-12-29&end=2026-01-05",
	"start=2025-12-01&end=2026-02-01",
}

// queryRange is the [start, endExclusive) dates query asks for.
func queryRange(t testing.TB, query string) (time.Time, time.Time) {
	t.Helper()
	start, endExclusive, err := calendarEventQueryRange(httptest.NewRequest(http.MethodGet, "/?"+query, nil), time.Now())
	if err != nil {
		t.Fatalf("range of ?%s: %v", query, err)
	}
	return start, endExclusive
}

// windowCorpusDates are the dates the corpus places each kind of event on:
// every date from eight days before to six days after each edge of each
// range requested, and dates far before and after every range.
func windowCorpusDates(t testing.TB) []time.Time {
	t.Helper()
	seen := map[time.Time]bool{}
	var dates []time.Time
	add := func(date time.Time) {
		if !seen[date] {
			seen[date] = true
			dates = append(dates, date)
		}
	}
	for _, query := range windowCorpusQueries {
		start, endExclusive := queryRange(t, query)
		for _, edge := range []time.Time{start, endExclusive} {
			for offset := -8; offset <= 6; offset++ {
				add(edge.AddDate(0, 0, offset))
			}
		}
	}
	add(time.Date(2024, 6, 15, 0, 0, 0, 0, time.UTC))
	add(time.Date(2027, 9, 10, 0, 0, 0, 0, time.UTC))
	return dates
}

// windowCorpusKind builds one kind of event placed on date d.
type windowCorpusKind struct {
	name  string
	build func(uid string, d time.Time) string
}

// fixedVTimezone defines tzid as a zone that is always offset from UTC.
func fixedVTimezone(tzid, offset string) string {
	return "BEGIN:VTIMEZONE\r\nTZID:" + tzid + "\r\nBEGIN:STANDARD\r\nDTSTART:19700101T000000\r\n" +
		"TZOFFSETFROM:" + offset + "\r\nTZOFFSETTO:" + offset + "\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n"
}

var windowCorpusZones = fixedVTimezone("Custom/East14", "+1400") + fixedVTimezone("Custom/West12", "-1200") +
	fixedVTimezone("Custom/East23", "+2330") + fixedVTimezone("Custom/West23", "-2330")

// windowCorpusObject is a calendar object of the corpus's zones and of one
// component per entry of components, each the content lines between its
// BEGIN and END.
func windowCorpusObject(uid, component string, components ...[]string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Window corpus//EN\r\n")
	b.WriteString(windowCorpusZones)
	for _, lines := range components {
		b.WriteString("BEGIN:" + component + "\r\nUID:" + uid + "\r\nDTSTAMP:20250101T000000Z\r\nSUMMARY:" + uid + "\r\n")
		for _, line := range lines {
			b.WriteString(line + "\r\n")
		}
		b.WriteString("END:" + component + "\r\n")
	}
	b.WriteString("END:VCALENDAR\r\n")
	return b.String()
}

func corpusDay(d time.Time, days int) string {
	return d.AddDate(0, 0, days).Format("20060102")
}

// corpusEvent is a kind of one VEVENT whose lines lines(d) builds.
func corpusEvent(name string, lines func(d time.Time) []string) windowCorpusKind {
	return windowCorpusKind{name: name, build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT", lines(d))
	}}
}

// windowCorpusKinds is every kind of event the window has to keep a
// candidate when the month filter keeps it.
var windowCorpusKinds = []windowCorpusKind{
	corpusEvent("utc-across-midnight", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T233000Z", "DTEND:" + corpusDay(d, 1) + "T003000Z"}
	}),
	corpusEvent("utc-at-midnight", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T000000Z", "DTEND:" + corpusDay(d, 0) + "T001500Z"}
	}),
	corpusEvent("floating-across-midnight", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T233000", "DTEND:" + corpusDay(d, 1) + "T003000"}
	}),
	corpusEvent("all-day", func(d time.Time) []string {
		return []string{"DTSTART;VALUE=DATE:" + corpusDay(d, 0), "DTEND;VALUE=DATE:" + corpusDay(d, 1)}
	}),
	corpusEvent("all-day-spanning", func(d time.Time) []string {
		return []string{"DTSTART;VALUE=DATE:" + corpusDay(d, -3), "DTEND;VALUE=DATE:" + corpusDay(d, 2)}
	}),
	corpusEvent("kiritimati-after-midnight", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Pacific/Kiritimati:" + corpusDay(d, 0) + "T003000", "DTEND;TZID=Pacific/Kiritimati:" + corpusDay(d, 0) + "T013000"}
	}),
	corpusEvent("gmt-minus-12-before-midnight", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Etc/GMT+12:" + corpusDay(d, 0) + "T233000", "DTEND;TZID=Etc/GMT+12:" + corpusDay(d, 0) + "T235900"}
	}),
	corpusEvent("east14-after-midnight", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/East14:" + corpusDay(d, 0) + "T000000", "DTEND;TZID=Custom/East14:" + corpusDay(d, 0) + "T003000"}
	}),
	corpusEvent("west12-before-midnight", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/West12:" + corpusDay(d, 0) + "T233000", "DTEND;TZID=Custom/West12:" + corpusDay(d, 0) + "T235900"}
	}),
	corpusEvent("east23-after-midnight", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/East23:" + corpusDay(d, 0) + "T000000", "DTEND;TZID=Custom/East23:" + corpusDay(d, 0) + "T003000"}
	}),
	corpusEvent("west23-before-midnight", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/West23:" + corpusDay(d, 0) + "T233000", "DTEND;TZID=Custom/West23:" + corpusDay(d, 0) + "T235900"}
	}),
	corpusEvent("zoned-date-west23", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/West23;VALUE=DATE:" + corpusDay(d, 0), "DTEND;TZID=Custom/West23;VALUE=DATE:" + corpusDay(d, 1)}
	}),
	corpusEvent("zoned-date-east23", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/East23;VALUE=DATE:" + corpusDay(d, 0), "DTEND;TZID=Custom/East23;VALUE=DATE:" + corpusDay(d, 1)}
	}),
	corpusEvent("duration", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -2) + "T220000Z", "DURATION:P2D"}
	}),
	corpusEvent("all-day-duration", func(d time.Time) []string {
		return []string{"DTSTART;VALUE=DATE:" + corpusDay(d, 0), "DURATION:P3D"}
	}),
	corpusEvent("start-only", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T233000Z"}
	}),
	corpusEvent("unreadable-start", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T2330", "DTEND:" + corpusDay(d, 1) + "T003000Z"}
	}),
	corpusEvent("unreadable-start-no-end", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T2330"}
	}),
	corpusEvent("end-before-start", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T233000Z", "DTEND:" + corpusDay(d, 0) + "T010000Z"}
	}),
	corpusEvent("long-span", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -20) + "T100000Z", "DTEND:" + corpusDay(d, 0) + "T100000Z"}
	}),
	corpusEvent("no-start", func(d time.Time) []string {
		return []string{"DTEND:" + corpusDay(d, 0) + "T100000Z"}
	}),
	{name: "todo", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VTODO", []string{"DTSTART:" + corpusDay(d, 0) + "T100000Z", "DUE:" + corpusDay(d, 0) + "T110000Z"})
	}},
	{name: "detached-override", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT", []string{
			"RECURRENCE-ID:" + corpusDay(d, -30) + "T100000Z", "DTSTART:" + corpusDay(d, 0) + "T100000Z", "DTEND:" + corpusDay(d, 0) + "T110000Z",
		})
	}},
	corpusEvent("weekly-until-utc", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -35) + "T233000Z", "DTEND:" + corpusDay(d, -34) + "T003000Z", "RRULE:FREQ=WEEKLY;UNTIL=" + corpusDay(d, 0) + "T233000Z"}
	}),
	corpusEvent("daily-until-date", func(d time.Time) []string {
		return []string{"DTSTART;VALUE=DATE:" + corpusDay(d, -10), "DTEND;VALUE=DATE:" + corpusDay(d, -9), "RRULE:FREQ=DAILY;UNTIL=" + corpusDay(d, 0)}
	}),
	corpusEvent("west12-weekly-until-utc", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/West12:" + corpusDay(d, -21) + "T233000", "DTEND;TZID=Custom/West12:" + corpusDay(d, -21) + "T235900", "RRULE:FREQ=WEEKLY;UNTIL=" + corpusDay(d, 1) + "T113000Z"}
	}),
	corpusEvent("east14-daily-until-date", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/East14:" + corpusDay(d, -14) + "T003000", "DTEND;TZID=Custom/East14:" + corpusDay(d, -14) + "T013000", "RRULE:FREQ=DAILY;UNTIL=" + corpusDay(d, 0)}
	}),
	corpusEvent("west23-daily-until-local", func(d time.Time) []string {
		return []string{"DTSTART;TZID=Custom/West23:" + corpusDay(d, -7) + "T233000", "DTEND;TZID=Custom/West23:" + corpusDay(d, -7) + "T235900", "RRULE:FREQ=DAILY;UNTIL=" + corpusDay(d, 0) + "T233000"}
	}),
	corpusEvent("floating-daily-until-floating", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -7) + "T233000", "DTEND:" + corpusDay(d, -7) + "T235900", "RRULE:FREQ=DAILY;UNTIL=" + corpusDay(d, 0) + "T233000"}
	}),
	corpusEvent("weekly-until-duration", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -16) + "T220000Z", "DURATION:P2D", "RRULE:FREQ=WEEKLY;UNTIL=" + corpusDay(d, -2) + "T220000Z"}
	}),
	corpusEvent("zoned-weekly-until-duration", func(d time.Time) []string {
		return []string{"DTSTART;TZID=America/New_York:" + corpusDay(d, -16) + "T220000", "DURATION:P2D", "RRULE:FREQ=WEEKLY;UNTIL=" + corpusDay(d, -1) + "T040000Z"}
	}),
	corpusEvent("zoned-rdate-period", func(d time.Time) []string {
		return []string{"DTSTART;TZID=America/New_York:" + corpusDay(d, -30) + "T220000", "DURATION:PT1H", "RDATE;VALUE=PERIOD;TZID=America/New_York:" + corpusDay(d, -2) + "T220000/P2D"}
	}),
	corpusEvent("daily-count", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -4) + "T233000Z", "DTEND:" + corpusDay(d, -3) + "T003000Z", "RRULE:FREQ=DAILY;COUNT=5"}
	}),
	corpusEvent("weekly-count-all-day", func(d time.Time) []string {
		return []string{"DTSTART;VALUE=DATE:" + corpusDay(d, -14), "DTEND;VALUE=DATE:" + corpusDay(d, -11), "RRULE:FREQ=WEEKLY;COUNT=3"}
	}),
	corpusEvent("weekly-unbounded", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 0) + "T233000Z", "DTEND:" + corpusDay(d, 1) + "T003000Z", "RRULE:FREQ=WEEKLY"}
	}),
	corpusEvent("rdate-before-series", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, 60) + "T100000Z", "DTEND:" + corpusDay(d, 60) + "T110000Z", "RRULE:FREQ=DAILY;COUNT=2", "RDATE:" + corpusDay(d, 0) + "T100000Z"}
	}),
	corpusEvent("rdate-after-series", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -60) + "T100000Z", "DTEND:" + corpusDay(d, -60) + "T110000Z", "RRULE:FREQ=DAILY;COUNT=2", "RDATE:" + corpusDay(d, 0) + "T100000Z"}
	}),
	corpusEvent("rdate-only", func(d time.Time) []string {
		return []string{"DTSTART:" + corpusDay(d, -90) + "T100000Z", "DTEND:" + corpusDay(d, -90) + "T110000Z", "RDATE:" + corpusDay(d, -45) + "T100000Z," + corpusDay(d, 0) + "T100000Z"}
	}),
	{name: "override-after-series", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT",
			[]string{"DTSTART:" + corpusDay(d, -30) + "T100000Z", "DTEND:" + corpusDay(d, -30) + "T110000Z", "RRULE:FREQ=WEEKLY;UNTIL=" + corpusDay(d, -23) + "T235959Z"},
			[]string{"RECURRENCE-ID:" + corpusDay(d, -23) + "T100000Z", "DTSTART:" + corpusDay(d, 0) + "T100000Z", "DTEND:" + corpusDay(d, 0) + "T110000Z"})
	}},
	{name: "override-before-series", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT",
			[]string{"DTSTART:" + corpusDay(d, 30) + "T100000Z", "DTEND:" + corpusDay(d, 30) + "T110000Z", "RRULE:FREQ=WEEKLY;COUNT=3"},
			[]string{"RECURRENCE-ID:" + corpusDay(d, 37) + "T100000Z", "DTSTART:" + corpusDay(d, 0) + "T100000Z", "DTEND:" + corpusDay(d, 0) + "T110000Z"})
	}},
	{name: "override-without-end", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT",
			[]string{"DTSTART:" + corpusDay(d, -30) + "T100000Z", "DTEND:" + corpusDay(d, -30) + "T110000Z", "RRULE:FREQ=WEEKLY;UNTIL=" + corpusDay(d, -23) + "T235959Z"},
			[]string{"RECURRENCE-ID:" + corpusDay(d, -23) + "T100000Z", "DTSTART:" + corpusDay(d, 0) + "T100000Z"})
	}},
	{name: "single-event-override", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT",
			[]string{"DTSTART:" + corpusDay(d, 0) + "T100000Z", "DTEND:" + corpusDay(d, 0) + "T110000Z"},
			[]string{"RECURRENCE-ID:" + corpusDay(d, 0) + "T100000Z", "DTSTART:" + corpusDay(d, -40) + "T100000Z", "DTEND:" + corpusDay(d, -40) + "T110000Z"})
	}},
	{name: "single-event-orphan-override", build: func(uid string, d time.Time) string {
		return windowCorpusObject(uid, "VEVENT",
			[]string{"DTSTART:" + corpusDay(d, 0) + "T100000Z", "DTEND:" + corpusDay(d, 0) + "T110000Z"},
			[]string{"RECURRENCE-ID:" + corpusDay(d, 5) + "T100000Z", "DTSTART:" + corpusDay(d, -40) + "T100000Z", "DTEND:" + corpusDay(d, -40) + "T110000Z"})
	}},
}

// windowCorpusMember is a stored event of the corpus, with whether the
// sharee is denied reading it and granted writing it.
type windowCorpusMember struct {
	uid, raw            string
	denied, writeGrants bool
}

// windowCorpusMembers is every kind placed on every corpus date, in an order
// unrelated to their dates, so the order they are stored in, which their
// last_modified follows, is not the order their dates have.
func windowCorpusMembers(t testing.TB) []windowCorpusMember {
	t.Helper()
	var members []windowCorpusMember
	for _, kind := range windowCorpusKinds {
		for _, d := range windowCorpusDates(t) {
			uid := kind.name + "-" + d.Format("20060102")
			members = append(members, windowCorpusMember{uid: uid, raw: kind.build(uid, d)})
		}
	}
	shuffle := rand.New(rand.NewPCG(1, 2))
	shuffle.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
	for i := range members {
		members[i].denied = i%7 == 3
		members[i].writeGrants = i%5 == 1
	}
	return members
}

// windowCorpus is an owner's calendar holding the corpus, shared with a
// sharee who may read it, except for the members denied to the sharee, and
// write the members granted, and a second calendar of the owner's alone.
type windowCorpus struct {
	database       *store.Store
	owner, sharee  *store.User
	corpus, second int64
}

func seedWindowCorpus(t *testing.T) windowCorpus {
	t.Helper()
	database := newUIPostgresStore(t)
	ctx := t.Context()
	newUser := func(name string) *store.User {
		t.Helper()
		user, err := database.Users.UpsertOAuthUser(ctx, name, name+"@example.test", name, name)
		if err != nil {
			t.Fatal(err)
		}
		return user
	}
	newCalendar := func(owner *store.User, name string) int64 {
		t.Helper()
		cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return cal.ID
	}
	put := func(calendarID int64, uid, raw string) {
		t.Helper()
		if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: calendarID, UID: uid, ResourceName: uid + ".ics", RawICAL: raw, ETag: uid}); err != nil {
			t.Fatalf("store %s: %v", uid, err)
		}
	}
	setACL := func(path string, entries ...store.ACLEntry) {
		t.Helper()
		if err := database.ACLEntries.SetACL(ctx, path, entries); err != nil {
			t.Fatal(err)
		}
	}

	c := windowCorpus{database: database, owner: newUser("owner"), sharee: newUser("sharee")}
	c.corpus = newCalendar(c.owner, "Corpus")
	c.second = newCalendar(c.owner, "Second")
	shareeHref := acl.PrincipalHref(c.sharee.ID)
	setACL(calendarACLResourcePath(c.corpus), store.ACLEntry{PrincipalHref: shareeHref, IsGrant: true, Privilege: "read"})
	for _, member := range windowCorpusMembers(t) {
		put(c.corpus, member.uid, member.raw)
		var entries []store.ACLEntry
		if member.denied {
			entries = append(entries, store.ACLEntry{PrincipalHref: shareeHref, IsGrant: false, Privilege: "read", Position: len(entries)})
		}
		if member.writeGrants {
			entries = append(entries, store.ACLEntry{PrincipalHref: shareeHref, IsGrant: true, Privilege: "write-content", Position: len(entries)})
		}
		if entries != nil {
			setACL(calendarEventResourcePath(c.corpus, member.uid+".ics"), entries...)
		}
	}
	for _, kind := range windowCorpusKinds[:4] {
		uid := "second-" + kind.name
		put(c.second, uid, kind.build(uid, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)))
	}
	return c
}

// Each events listing reads only the window of the calendar a range can
// show, and answers every range with what it answered reading the whole
// calendar -- the same events, in the same order, with the same content --
// for every kind of event, wherever it lies against the range's edges, and
// for the owner and a sharee whose access some events' own ACLs decide. The
// listings read whole drop only the events of the classes
// windowDropClass names, each for every kind of corpus event of the class.
func TestPostgres_EventsJSONWindowAnswersAsTheWholeCalendar(t *testing.T) {
	c := seedWindowCorpus(t)
	allRows, err := c.database.Events.ListForCalendar(t.Context(), c.corpus)
	if err != nil {
		t.Fatal(err)
	}
	rawByUID := make(map[string]string, len(allRows))
	for _, ev := range allRows {
		rawByUID[ev.UID] = ev.RawICAL
	}

	dropped := map[string]map[string]bool{}
	for _, user := range []*store.User{c.owner, c.sharee} {
		for _, calendarID := range []int64{c.corpus, 0} {
			for _, query := range windowCorpusQueries {
				name := fmt.Sprintf("%s/calendar=%d/%s", user.OAuthSubject, calendarID, query)
				t.Run(name, func(t *testing.T) {
					counted := &rowCountingEventRepo{EventRepository: c.database.Events}
					windowed := listedEntries(t, serveEventsJSON(t, withEvents(c.database, counted), user, calendarID, query))
					whole := listedEntries(t, serveEventsJSON(t, withEvents(c.database, wholeCalendarEventRepo{c.database.Events}), user, calendarID, query))
					if len(windowed) == 0 {
						t.Fatal("the range lists no events")
					}

					listedWindowed := map[string]bool{}
					for _, entry := range windowed {
						listedWindowed[entry.uid] = true
					}
					var kept []listedEntry
					var droppedUIDs []string
					for _, entry := range whole {
						if listedWindowed[entry.uid] {
							kept = append(kept, entry)
							continue
						}
						droppedUIDs = append(droppedUIDs, entry.uid)
						class := windowDropClass(t, entry, rawByUID[entry.uid])
						if class == "" {
							t.Errorf("the window dropped %s, which no accepted class covers: %s", entry.uid, entry.raw)
							continue
						}
						if dropped[class] == nil {
							dropped[class] = map[string]bool{}
						}
						dropped[class][corpusKindName(entry.uid)] = true
					}
					if !slices.EqualFunc(windowed, kept, func(a, b listedEntry) bool { return string(a.raw) == string(b.raw) }) {
						t.Errorf("the windowed listing differs from the whole calendar's beyond the entries it drops\nwindowed %v\nwhole    %v", entryUIDs(windowed), entryUIDs(kept))
					}
					if user == c.owner {
						for _, uid := range masterDatedSingleEvents(t, rawByUID, query) {
							if !listedWindowed[uid] {
								t.Errorf("the window drops %s on its master's date", uid)
							}
						}
					}

					if calendarID != 0 {
						if counted.rows >= len(allRows) {
							t.Errorf("the listing read %d rows of a calendar of %d", counted.rows, len(allRows))
						}
						want := slices.DeleteFunc(monthFilteredUIDs(t, c.database, user, c.corpus, query), func(uid string) bool { return slices.Contains(droppedUIDs, uid) })
						if got := entryUIDs(windowed); !slices.Equal(got, want) {
							t.Errorf("listed %v, the month filter over the whole calendar keeps %v besides the entries dropped", got, want)
						}
					}
				})
			}
		}
	}

	want := map[string]map[string]bool{
		"finished COUNT series": {"daily-count": true, "weekly-count-all-day": true, "override-before-series": true},
	}
	if !reflect.DeepEqual(dropped, want) {
		t.Errorf("the window dropped the kinds %v, want %v", dropped, want)
	}
}

// listedEntry is one event an events listing lists: its UID and its JSON
// as the listing wrote it.
type listedEntry struct {
	uid     string
	raw     json.RawMessage
	payload map[string]any
}

func listedEntries(t testing.TB, body []byte) []listedEntry {
	t.Helper()
	var raws []json.RawMessage
	if err := json.Unmarshal(body, &raws); err != nil {
		t.Fatalf("decode events JSON: %v", err)
	}
	entries := make([]listedEntry, 0, len(raws))
	for _, raw := range raws {
		entry := listedEntry{raw: raw}
		if err := json.Unmarshal(raw, &entry.payload); err != nil {
			t.Fatalf("decode event %s: %v", raw, err)
		}
		entry.uid = entry.payload["uid"].(string)
		entries = append(entries, entry)
	}
	return entries
}

func entryUIDs(entries []listedEntry) []string {
	uids := make([]string, 0, len(entries))
	for _, entry := range entries {
		uids = append(uids, entry.uid)
	}
	return uids
}

// corpusKindName is the kind of the corpus event uid names.
func corpusKindName(uid string) string {
	return uid[:strings.LastIndex(uid, "-")]
}

// windowDropClass names the class of an entry the windowed listing may drop
// from the listing of the whole calendar, or "" for one it may not. The
// month filter keeps a series bounded by COUNT for every range after it,
// which the stored bounds end: the browser draws nothing of an entry listing
// no instance and no placed override.
func windowDropClass(t testing.TB, entry listedEntry, raw string) string {
	t.Helper()
	instances, recurs := entry.payload["instances"]
	if !recurs {
		return ""
	}
	_, placesOverrides := entry.payload["overrideInstances"]
	if len(instances.([]any)) == 0 && !placesOverrides && strings.Contains(corpusMaster(raw)["RRULE"], "COUNT=") {
		return "finished COUNT series"
	}
	return ""
}

// masterDatedSingleEvents are the corpus events whose master carries no RRULE
// or RDATE beside an override, and whose master's date the range query holds.
// The views list such an event at its master's own date even where the
// override names that DTSTART, as the DAV reports match it there: neither
// applies RFC 5545's replacement to a master that does not recur.
func masterDatedSingleEvents(t testing.TB, rawByUID map[string]string, query string) []string {
	t.Helper()
	start, endExclusive := queryRange(t, query)
	var uids []string
	for uid := range rawByUID {
		switch corpusKindName(uid) {
		case "single-event-override", "single-event-orphan-override":
		default:
			continue
		}
		date, err := time.Parse("20060102", uid[strings.LastIndex(uid, "-")+1:])
		if err != nil {
			t.Fatalf("corpus date of %s: %v", uid, err)
		}
		if !date.Before(start) && date.Before(endExclusive) {
			uids = append(uids, uid)
		}
	}
	return uids
}

// corpusMaster reads the master VEVENT of a corpus object as its property
// values by name.
func corpusMaster(raw string) map[string]string {
	var master, current map[string]string
	for _, line := range ical.UnfoldLines(raw) {
		switch line {
		case "BEGIN:VEVENT":
			current = map[string]string{}
			continue
		case "END:VEVENT":
			if _, override := current["RECURRENCE-ID"]; !override {
				master = current
			}
			current = nil
			continue
		}
		if current != nil {
			if key, _, value, ok := parseICalProperty(line); ok {
				current[key] = value
			}
		}
	}
	return master
}

// monthFilteredUIDs is what the single-calendar listing listed before it
// read a window: the month filter over every event of the calendar the user
// may read, in ListForCalendar's order.
func monthFilteredUIDs(t *testing.T, database *store.Store, user *store.User, calendarID int64, query string) []string {
	t.Helper()
	ctx := t.Context()
	cal, err := database.Calendars.GetAccessible(ctx, calendarID, user.ID)
	if err != nil || cal == nil {
		t.Fatalf("calendar %d for %s: %v %v", calendarID, user.OAuthSubject, cal, err)
	}
	events, err := database.Events.ListForCalendar(ctx, calendarID)
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(&config.Config{}, database, nil, dav.ValidateCalendarObject, dav.EventInstances)
	readable, err := handler.filterReadableCalendarEvents(ctx, user, cal, events)
	if err != nil {
		t.Fatal(err)
	}
	start, endExclusive := queryRange(t, query)
	uids := []string{}
	for _, ev := range filterEventsForMonth(readable, start, endExclusive.Add(-time.Nanosecond)) {
		uids = append(uids, ev.event.UID)
	}
	return uids
}

// without is the entries of a that b lacks.
func without(a, b []string) []string {
	var missing []string
	for _, entry := range a {
		if !slices.Contains(b, entry) {
			missing = append(missing, entry)
		}
	}
	return missing
}

// A month's listing reads the events the month can show, however many years
// of events the calendar holds around it.
func TestPostgres_EventsJSONReadsOnlyTheRequestedWindow(t *testing.T) {
	database := newUIPostgresStore(t)
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "owner", "owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Years"})
	if err != nil {
		t.Fatal(err)
	}
	const before, after, inside = 200, 200, 5
	seedDailyEvents(t, database, cal.ID, time.Date(2024, 1, 1, 9, 0, 0, 0, time.UTC), before)
	seedDailyEvents(t, database, cal.ID, time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC), inside)
	seedDailyEvents(t, database, cal.ID, time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC), after)

	for _, calendarID := range []int64{cal.ID, 0} {
		counted := &rowCountingEventRepo{EventRepository: database.Events}
		body := serveEventsJSON(t, withEvents(database, counted), owner, calendarID, "year=2026&month=3")
		if got := len(listedUIDs(t, body)); got != inside {
			t.Errorf("calendar=%d: March lists %d events, want %d", calendarID, got, inside)
		}
		if counted.rows != inside {
			t.Errorf("calendar=%d: March read %d of the calendar's %d events, want the %d it shows", calendarID, counted.rows, before+inside+after, inside)
		}
	}
}

// seedDailyEvents stores n one-hour events, one a day from first.
func seedDailyEvents(t testing.TB, database *store.Store, calendarID int64, first time.Time, n int) {
	t.Helper()
	for i := range n {
		start := first.AddDate(0, 0, i)
		uid := fmt.Sprintf("event-%s", start.Format("20060102"))
		raw := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Client//EN\r\n" +
			"BEGIN:VEVENT\r\nUID:" + uid + "\r\nDTSTAMP:20140101T000000Z\r\nSUMMARY:Daily note\r\n" +
			"DESCRIPTION:" + strings.Repeat("A line of notes for the day. ", 20) + "\r\n" +
			"DTSTART:" + start.Format("20060102T150405Z") + "\r\nDTEND:" + start.Add(time.Hour).Format("20060102T150405Z") + "\r\n" +
			"END:VEVENT\r\nEND:VCALENDAR\r\n"
		if _, err := database.Events.Upsert(context.Background(), store.Event{CalendarID: calendarID, UID: uid, ResourceName: uid + ".ics", RawICAL: raw, ETag: uid}); err != nil {
			t.Fatalf("store %s: %v", uid, err)
		}
	}
}

// BenchmarkCalendarEventsJSONLargeCalendarPostgres is
// BenchmarkCalendarEventsJSONLargeCalendar against PostgreSQL: one month
// view of a calendar of 5000 single events, one a day from 2014, of which
// the month holds 31. rows/op is how many events the store hands the handler.
func BenchmarkCalendarEventsJSONLargeCalendarPostgres(b *testing.B) {
	database := store.New(pgtest.Open(b, "calcard_ui_bench", pgtest.RepoPath(b, "db.sql"), 5))
	ctx := context.Background()
	owner, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "owner", "owner")
	if err != nil {
		b.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Years"})
	if err != nil {
		b.Fatal(err)
	}
	seedDailyEvents(b, database, cal.ID, time.Date(2014, 1, 1, 9, 0, 0, 0, time.UTC), 5000)
	counted := &rowCountingEventRepo{EventRepository: database.Events}
	handler := NewHandler(&config.Config{}, withEvents(database, counted), nil, dav.ValidateCalendarObject, dav.EventInstances)
	b.ReportAllocs()
	requests := 0
	for b.Loop() {
		w := httptest.NewRecorder()
		handler.GetCalendarEventsJSON(w, eventsJSONRequest(owner, cal.ID, "start=2024-03-01&end=2024-04-01"))
		if w.Code != http.StatusOK {
			b.Fatalf("events JSON status = %d", w.Code)
		}
		requests++
	}
	b.ReportMetric(float64(counted.rows)/float64(requests), "rows/op")
}
