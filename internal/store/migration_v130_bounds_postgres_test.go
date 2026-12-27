package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	icalpkg "github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// boundsCase is one stored event of a v1.2.0 database: its body, the bounds
// the release stored for it, and the bounds v1.3.0.sql leaves it with.
type boundsCase struct {
	uid                    string
	body                   string
	storedStart, storedEnd string
	wantStart, wantEnd     string
}

var (
	sentinelStart = icalpkg.RecurrenceStartSentinel.Format(time.RFC3339)
	sentinelUntil = icalpkg.RecurrenceUntilSentinel.Format(time.RFC3339)
)

// boundsObject is a calendar object of uid made of components, each a
// component name followed by its content lines.
func boundsObject(uid string, components ...[]string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	for _, component := range components {
		b.WriteString("BEGIN:" + component[0] + "\r\nUID:" + uid + "\r\nDTSTAMP:20260101T000000Z\r\n")
		for _, line := range component[1:] {
			b.WriteString(line + "\r\n")
		}
		b.WriteString("END:" + component[0] + "\r\n")
	}
	b.WriteString("END:VCALENDAR\r\n")
	return b.String()
}

// singleInstanceBoundsCases are events whose master does not recur but carries
// an override, stored with the bounds of the override alone, each of which the
// upgrade widens, and tasks placed by a DUE alone, which it opens; and events
// it leaves as they are, some carrying an override:
// series and a one-off stored as a write stores them, series whose master's
// DURATION leaves dtend empty and whose overrides fall inside their finite
// bounds, an override already spanning its master, and a detached-only object
// the v1.2.0 repair opened.
func singleInstanceBoundsCases() (widened, untouched []boundsCase) {
	master := []string{"VEVENT", "DTSTART:20260310T100000Z", "DTEND:20260310T110000Z"}
	override := func(recurrenceID, start, end string) []string {
		return []string{"VEVENT", "RECURRENCE-ID:" + recurrenceID, "DTSTART:" + start, "DTEND:" + end}
	}
	const newYork = "BEGIN:VTIMEZONE\r\nTZID:America/New_York\r\n" +
		"BEGIN:DAYLIGHT\r\nDTSTART:20070311T020000\r\nTZOFFSETFROM:-0500\r\nTZOFFSETTO:-0400\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=2SU\r\nEND:DAYLIGHT\r\n" +
		"BEGIN:STANDARD\r\nDTSTART:20071104T020000\r\nTZOFFSETFROM:-0400\r\nTZOFFSETTO:-0500\r\nRRULE:FREQ=YEARLY;BYMONTH=11;BYDAY=1SU\r\nEND:STANDARD\r\n" +
		"END:VTIMEZONE\r\n"
	widened = []boundsCase{
		{uid: "orphan-after", body: boundsObject("orphan-after", master, override("20260315T100000Z", "20260320T100000Z", "20260320T110000Z")),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: "2026-03-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-03-20T11:00:00Z"},
		{uid: "orphan-before", body: boundsObject("orphan-before", master, override("20260315T100000Z", "20260201T100000Z", "20260201T110000Z")),
			storedStart: "2026-02-01T10:00:00Z", storedEnd: "2026-02-01T11:00:00Z", wantStart: "2026-02-01T10:00:00Z", wantEnd: "2026-03-10T11:00:00Z"},
		{uid: "replacing", body: boundsObject("replacing", master, override("20260310T100000Z", "20260401T100000Z", "20260401T110000Z")),
			storedStart: "2026-04-01T10:00:00Z", storedEnd: "2026-04-01T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-04-01T11:00:00Z"},
		{uid: "all-day", body: boundsObject("all-day", []string{"VEVENT", "DTSTART;VALUE=DATE:20260310", "DTEND;VALUE=DATE:20260312"},
			[]string{"VEVENT", "RECURRENCE-ID;VALUE=DATE:20260310", "DTSTART;VALUE=DATE:20260301", "DTEND;VALUE=DATE:20260302"}),
			storedStart: "2026-03-01T00:00:00Z", storedEnd: "2026-03-02T00:00:00Z", wantStart: "2026-03-01T00:00:00Z", wantEnd: "2026-03-12T00:00:00Z"},
		// The master's DURATION ends it where its dtstart plus that DURATION
		// does; a DATE master's reaches the end of the last day it enters.
		{uid: "duration", body: boundsObject("duration", []string{"VEVENT", "DTSTART:20260310T100000Z", "DURATION:PT3H"},
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: "2026-03-10T13:00:00Z"},
		{uid: "all-day-duration", body: boundsObject("all-day-duration", []string{"VEVENT", "DTSTART;VALUE=DATE:20260310", "DURATION:P1DT1H"},
			[]string{"VEVENT", "RECURRENCE-ID;VALUE=DATE:20260317", "DTSTART;VALUE=DATE:20260301", "DTEND;VALUE=DATE:20260302"}),
			storedStart: "2026-03-01T00:00:00Z", storedEnd: "2026-03-02T00:00:00Z", wantStart: "2026-03-01T00:00:00Z", wantEnd: "2026-03-12T00:00:00Z"},
		// A DURATION no interval reads is opened instead, as a write opens it.
		{uid: "negative-duration", body: boundsObject("negative-duration", []string{"VEVENT", "DTSTART:20260310T100000Z", "DURATION:-PT1H"},
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: sentinelUntil},
		// Only the master's own DURATION ends it, as a write reads it: not an
		// alarm's nested in it, nor an override's.
		{uid: "alarm-duration", body: boundsObject("alarm-duration", []string{"VEVENT", "DTSTART:20260310T100000Z",
			"BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Reminder", "TRIGGER:-PT15M", "REPEAT:2", "DURATION:PT10H", "END:VALARM", "DURATION:PT1H"},
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: "2026-03-10T11:00:00Z"},
		{uid: "override-duration", body: boundsObject("override-duration", []string{"VEVENT", "DTSTART:20260310T100000Z", "DURATION:PT1H"},
			[]string{"VEVENT", "RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DURATION:PT5H"}),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T15:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: "2026-03-10T11:00:00Z"},
		// A master whose own DURATION does not end it -- one given twice, or
		// none above zero beside a longer alarm's -- is opened, as a write
		// opens it.
		{uid: "two-durations", body: boundsObject("two-durations", []string{"VEVENT", "DTSTART:20260310T100000Z", "DURATION:PT1H", "DURATION:PT2H"},
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: sentinelUntil},
		{uid: "zero-duration-with-alarm", body: boundsObject("zero-duration-with-alarm", []string{"VEVENT", "DTSTART:20260310T100000Z", "DURATION:PT0S",
			"BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Reminder", "TRIGGER:-PT15M", "REPEAT:1", "DURATION:PT1H", "END:VALARM"},
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: sentinelUntil},
		{uid: "todo", body: boundsObject("todo", []string{"VTODO", "DUE:20260310T100000Z"},
			[]string{"VTODO", "RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DURATION:PT1H"}),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: sentinelStart, wantEnd: sentinelUntil},
		{uid: "folded", body: strings.Replace(boundsObject("folded", master, override("20260315T100000Z", "20260320T100000Z", "20260320T110000Z")),
			"RECURRENCE-ID", "RECURR\r\n ENCE-ID", 1),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: "2026-03-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-03-20T11:00:00Z"},
		// Property names match in any case, whatever the collation of raw_ical.
		{uid: "lowercase", body: strings.Replace(boundsObject("lowercase", master, override("20260315T100000Z", "20260520T100000Z", "20260520T110000Z")),
			"RECURRENCE-ID", "recurrence-id", 1),
			storedStart: "2026-05-20T10:00:00Z", storedEnd: "2026-05-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-05-20T11:00:00Z"},
		{uid: "mixed-case", body: strings.Replace(boundsObject("mixed-case", master, override("20260315T100000Z", "20260520T100000Z", "20260520T110000Z")),
			"RECURRENCE-ID", "Recurrence-Id", 1),
			storedStart: "2026-05-20T10:00:00Z", storedEnd: "2026-05-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-05-20T11:00:00Z"},
		{uid: "folded-lowercase", body: strings.Replace(boundsObject("folded-lowercase", master, override("20260315T100000Z", "20260520T100000Z", "20260520T110000Z")),
			"RECURRENCE-ID", "recurrence-i\r\n d", 1),
			storedStart: "2026-05-20T10:00:00Z", storedEnd: "2026-05-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-05-20T11:00:00Z"},
		// A VTIMEZONE's rules are no RRULE of the master.
		{uid: "zoned", body: strings.Replace(boundsObject("zoned",
			[]string{"VEVENT", "DTSTART;TZID=America/New_York:20260310T060000", "DTEND;TZID=America/New_York:20260310T070000"},
			override("20260315T100000Z", "20260320T100000Z", "20260320T110000Z")),
			"PRODID:-//Test//EN\r\n", "PRODID:-//Test//EN\r\n"+newYork, 1),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: "2026-03-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-03-20T11:00:00Z"},
		// An RRULE without a value makes nothing recur, as a write reads it.
		{uid: "empty-rrule", body: boundsObject("empty-rrule", append(append([]string{}, master...), "RRULE:"),
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: "2026-03-10T11:00:00Z"},
		{uid: "blank-rrule", body: boundsObject("blank-rrule", append(append([]string{}, master...), "RRULE: \t"),
			override("20260317T100000Z", "20260301T100000Z", "20260301T110000Z")),
			storedStart: "2026-03-01T10:00:00Z", storedEnd: "2026-03-01T11:00:00Z", wantStart: "2026-03-01T10:00:00Z", wantEnd: "2026-03-10T11:00:00Z"},
		// Recurrence properties of a component nested in the master are not
		// the master's.
		{uid: "nested-rrule", body: boundsObject("nested-rrule", append(append([]string{}, master...),
			"BEGIN:X-CALCARD-NOTE", "RRULE:FREQ=DAILY", "RDATE:20260312T100000Z", "RECURRENCE-ID:20260310T100000Z", "END:X-CALCARD-NOTE"),
			override("20260315T100000Z", "20260320T100000Z", "20260320T110000Z")),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: "2026-03-20T11:00:00Z", wantStart: "2026-03-10T10:00:00Z", wantEnd: "2026-03-20T11:00:00Z"},
		// A task placed by its DUE alone was bounded from the RDATE or
		// RECURRENCE-ID after it, and is opened as a write now opens it.
		{uid: "due-rdate", body: boundsObject("due-rdate", []string{"VTODO", "DUE:20260310T100000Z", "RDATE:20260320T100000Z"}),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: sentinelUntil, wantStart: sentinelStart, wantEnd: sentinelUntil},
		{uid: "due-parameter-rdate", body: boundsObject("due-parameter-rdate", []string{"VTODO", "RDATE;VALUE=DATE:20260320", "DUE;VALUE=DATE:20260310"}),
			storedStart: "2026-03-20T00:00:00Z", storedEnd: sentinelUntil, wantStart: sentinelStart, wantEnd: sentinelUntil},
		{uid: "due-folded-lowercase", body: boundsObject("due-folded-lowercase", []string{"vtodo", "d\r\n ue:20260310T100000Z", "rdate:20260320T100000Z"}),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: sentinelUntil, wantStart: sentinelStart, wantEnd: sentinelUntil},
		{uid: "due-nested-dtstart", body: boundsObject("due-nested-dtstart", []string{"VTODO",
			"BEGIN:X-CALCARD-NOTE", "DTSTART:20260301T100000Z", "END:X-CALCARD-NOTE", "DUE:20260310T100000Z", "RDATE:20260320T100000Z"}),
			storedStart: "2026-03-20T10:00:00Z", storedEnd: sentinelUntil, wantStart: sentinelStart, wantEnd: sentinelUntil},
		{uid: "due-detached", body: boundsObject("due-detached", []string{"VTODO", "RECURRENCE-ID:20260317T100000Z", "DUE:20260310T100000Z"}),
			storedStart: "2026-03-17T10:00:00Z", storedEnd: sentinelUntil, wantStart: sentinelStart, wantEnd: sentinelUntil},
		{uid: "due-override", body: boundsObject("due-override", []string{"VTODO", "DTSTART:20260316T100000Z", "RRULE:FREQ=DAILY;COUNT=3"},
			[]string{"VTODO", "RECURRENCE-ID:20260317T100000Z", "DUE:20260310T100000Z"}),
			storedStart: "2026-03-16T10:00:00Z", storedEnd: sentinelUntil, wantStart: sentinelStart, wantEnd: sentinelUntil},
	}
	untouched = []boundsCase{
		// Only a VTODO's own DUE, beside no DTSTART of its own, places it.
		{uid: "todo-start-due-rdate", body: boundsObject("todo-start-due-rdate", []string{"VTODO", "DTSTART:20260310T100000Z", "DUE:20260310T110000Z", "RDATE:20260320T100000Z"})},
		{uid: "todo-nested-due", body: boundsObject("todo-nested-due", []string{"VTODO", "RDATE:20260320T100000Z", "DESCRIPTION:DUE:20260310T100000Z",
			"BEGIN:X-CALCARD-NOTE", "DUE:20260310T100000Z", "END:X-CALCARD-NOTE"})},
		{uid: "journal-rdate", body: boundsObject("journal-rdate", []string{"VJOURNAL", "RDATE:20260320T100000Z"})},
		{uid: "due-one-off", body: boundsObject("due-one-off", []string{"VTODO", "DUE:20260310T100000Z"})},
		{uid: "series", body: boundsObject("series", append(append([]string{}, master...), "RRULE:FREQ=DAILY;COUNT=3"),
			override("20260311T100000Z", "20260401T100000Z", "20260401T110000Z"))},
		{uid: "duration-series", body: boundsObject("duration-series", []string{"VEVENT", "DTSTART:20260310T100000Z", "DURATION:PT3H", "RRULE:FREQ=DAILY;COUNT=3"})},
		// Completed series whose DURATION leaves dtend empty, each with an
		// override inside the bounds a write stores for it.
		{uid: "completed-count-duration", body: boundsObject("completed-count-duration",
			[]string{"VEVENT", "DTSTART:20260101T100000Z", "DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=3"},
			override("20260102T100000Z", "20260102T120000Z", "20260102T130000Z"))},
		{uid: "completed-until-duration", body: boundsObject("completed-until-duration",
			[]string{"VEVENT", "DTSTART:20260101T100000Z", "DURATION:PT1H", "RRULE:FREQ=DAILY;UNTIL=20260103T100000Z"},
			override("20260102T100000Z", "20260102T120000Z", "20260102T130000Z"))},
		{uid: "lowercase-series", body: strings.Replace(boundsObject("lowercase-series",
			[]string{"VEVENT", "DTSTART:20260101T100000Z", "DURATION:PT1H", "rrule:FREQ=DAILY;COUNT=3"},
			override("20260102T100000Z", "20260102T120000Z", "20260102T130000Z")),
			"RECURRENCE-ID", "recurrence-id", 1)},
		// A series' own RRULE after a component nested in it, and one whose
		// parameters quote a colon, still make it recur.
		{uid: "series-rrule-after-alarm", body: boundsObject("series-rrule-after-alarm",
			[]string{"VEVENT", "DTSTART:20260101T100000Z", "DURATION:PT1H",
				"BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Reminder", "TRIGGER:-PT15M", "END:VALARM", "RRULE:FREQ=DAILY;COUNT=3"},
			override("20260102T100000Z", "20260102T120000Z", "20260102T130000Z"))},
		{uid: "series-quoted-rrule-parameter", body: boundsObject("series-quoted-rrule-parameter",
			[]string{"VEVENT", "DTSTART:20260101T100000Z", "DURATION:PT1H", `RRULE;X-NOTE="a:b":FREQ=DAILY;COUNT=3`},
			override("20260102T100000Z", "20260102T120000Z", "20260102T130000Z"))},
		{uid: "override-covering-master", body: boundsObject("override-covering-master", master, override("20260315T100000Z", "20260309T100000Z", "20260311T110000Z")),
			storedStart: "2026-03-09T10:00:00Z", storedEnd: "2026-03-11T11:00:00Z"},
		{uid: "detached-only", body: boundsObject("detached-only", override("20260115T100000Z", "20260115T100000Z", "20260115T110000Z"),
			override("20260615T100000Z", "20260615T100000Z", "20260615T110000Z")),
			storedStart: sentinelStart, storedEnd: sentinelUntil},
		{uid: "todo-series", body: boundsObject("todo-series", []string{"VTODO", "DTSTART:20260310T100000Z", "DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=2"})},
		{uid: "one-off", body: boundsObject("one-off", master)},
	}
	for i := range untouched {
		c := &untouched[i]
		if c.storedStart == "" {
			// Stored as a write stores it, which bounds a series beyond the
			// master and a one-off not at all.
			start, until := recurrenceBoundsFromICal(c.body)
			if start != nil {
				c.storedStart, c.storedEnd = start.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339)
			}
		}
		c.wantStart, c.wantEnd = c.storedStart, c.storedEnd
	}
	return widened, untouched
}

// writesDuration reports whether c's body carries a DURATION, whose stored end
// each run of the upgrade moves a day later.
func (c boundsCase) writesDuration() bool {
	return strings.Contains(strings.ToUpper(strings.Join(icalpkg.UnfoldLines(c.body), "\n")), "DURATION")
}

// endAfterRuns is the end of c's bounds once the upgrade has run runs times.
func (c boundsCase) endAfterRuns(t *testing.T, runs int) string {
	t.Helper()
	if c.wantEnd == "" || c.wantEnd == sentinelUntil || !c.writesDuration() {
		return c.wantEnd
	}
	end, err := time.Parse(time.RFC3339, c.wantEnd)
	if err != nil {
		t.Fatal(err)
	}
	return end.Add(time.Duration(runs) * 24 * time.Hour).Format(time.RFC3339)
}

// seedBoundsCase stores c in calendarID the way v1.2.0 stored it: the master's
// columns as a write reads them, and the bounds the release computed.
func seedBoundsCase(t *testing.T, pool *sql.DB, calendarID int64, c boundsCase) {
	t.Helper()
	_, _, _, dtstart, dtend, allDay := parseICalFields(c.body)
	if _, err := pool.Exec(`
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, dtstart, dtend, all_day, recurrence_start, recurrence_until, last_modified)
VALUES ($1, $2, $2 || '.ics', $3, 'etag', $4, $5, $6, NULLIF($7, '')::timestamptz, NULLIF($8, '')::timestamptz, NOW())`,
		calendarID, c.uid, c.body, dtstart, dtend, allDay, c.storedStart, c.storedEnd); err != nil {
		t.Fatalf("seed %s: %v", c.uid, err)
	}
}

// storedBounds reads the bounds and last_modified of every event of the pool
// by UID, each bound in RFC 3339 UTC, "" for NULL.
func storedBounds(t *testing.T, pool *sql.DB) map[string][3]string {
	t.Helper()
	rows, err := pool.Query(`SELECT uid, recurrence_start, recurrence_until, last_modified FROM events`)
	if err != nil {
		t.Fatalf("read bounds: %v", err)
	}
	defer rows.Close()
	format := func(value sql.NullTime) string {
		if !value.Valid {
			return ""
		}
		return value.Time.UTC().Format(time.RFC3339)
	}
	bounds := map[string][3]string{}
	for rows.Next() {
		var uid string
		var start, until sql.NullTime
		var lastModified time.Time
		if err := rows.Scan(&uid, &start, &until, &lastModified); err != nil {
			t.Fatalf("scan bounds: %v", err)
		}
		bounds[uid] = [3]string{format(start), format(until), lastModified.UTC().Format(time.RFC3339Nano)}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read bounds: %v", err)
	}
	return bounds
}

// The upgrade widens the bounds of exactly the events whose master does not
// recur but carries an override and whose stored bounds miss that master, and
// of the recurring objects holding a task placed by its DUE alone, to
// bounds holding every bound a write of the same body now stores, so a range
// on the master's date finds each of them. Every other event keeps its bounds,
// so a completed series stays out of a range long after it, except that each
// one carrying a DURATION then has its end moved a day later. No event's
// last_modified moves: the object did not change, so a client syncing by token
// is told of nothing, while the CTag of the calendar holding the widened events
// moves once for each repair and a calendar without any keeps its CTag and
// token. Applying the file again moves the ends of the DURATIONs once more and
// changes nothing else.
//
// The property names are matched whatever the collation of raw_ical: the
// database's, "C", a Turkish one, whose case mapping of I differs, and a
// nondeterministic one, under which PostgreSQL refuses any regular expression.
func TestPostgres_V130MigrationWidensTheBoundsOfASingleEventWithAnOverride(t *testing.T) {
	t.Run("database collation", func(t *testing.T) {
		testV130MigrationWidensTheBoundsOfASingleEventWithAnOverride(t, "")
	})
	t.Run("C collation", func(t *testing.T) {
		testV130MigrationWidensTheBoundsOfASingleEventWithAnOverride(t, "C")
	})
	t.Run("Turkish collation", func(t *testing.T) {
		testV130MigrationWidensTheBoundsOfASingleEventWithAnOverride(t, "tr-TR-x-icu")
	})
	t.Run("nondeterministic Turkish collation", func(t *testing.T) {
		testV130MigrationWidensTheBoundsOfASingleEventWithAnOverride(t, "v130_tr_ci")
	})
}

func testV130MigrationWidensTheBoundsOfASingleEventWithAnOverride(t *testing.T, collation string) {
	pool := newV119ReleasePool(t)
	applyV120Migration(t, pool)
	if collation == "v130_tr_ci" {
		if _, err := pool.Exec(`CREATE COLLATION v130_tr_ci (provider = icu, locale = 'tr-TR-u-ks-level2', deterministic = false)`); err != nil {
			t.Fatalf("create collation: %v", err)
		}
	}
	if collation != "" {
		if _, err := pool.Exec(fmt.Sprintf(`ALTER TABLE events ALTER COLUMN raw_ical TYPE TEXT COLLATE %q`, collation)); err != nil {
			t.Fatalf("set raw_ical collation: %v", err)
		}
	}
	repairedID := seedRepairCalendar(t, pool, "subject-single-instance")
	var untouchedID int64
	if err := pool.QueryRow(`INSERT INTO calendars (user_id, name) SELECT user_id, 'Untouched' FROM calendars WHERE id = $1 RETURNING id`,
		repairedID).Scan(&untouchedID); err != nil {
		t.Fatalf("seed untouched calendar: %v", err)
	}
	widened, untouched := singleInstanceBoundsCases()
	for _, c := range widened {
		seedBoundsCase(t, pool, repairedID, c)
	}
	for _, c := range untouched {
		seedBoundsCase(t, pool, repairedID, c)
		if c.writesDuration() {
			continue
		}
		c.uid = "elsewhere-" + c.uid
		seedBoundsCase(t, pool, untouchedID, c)
	}

	type collectionState struct {
		ctag       int64
		syncToken  time.Time
		lastMember time.Time
	}
	collection := func(id int64) collectionState {
		t.Helper()
		var state collectionState
		if err := pool.QueryRow(`SELECT ctag, updated_at, (SELECT max(last_modified) FROM events WHERE calendar_id = $1) FROM calendars WHERE id = $1`, id).
			Scan(&state.ctag, &state.syncToken, &state.lastMember); err != nil {
			t.Fatalf("read calendar %d: %v", id, err)
		}
		return state
	}

	for run := 1; run <= 2; run++ {
		beforeBounds := storedBounds(t, pool)
		beforeRepaired, beforeUntouched := collection(repairedID), collection(untouchedID)
		applyV130Migration(t, pool)
		after := storedBounds(t, pool)

		for _, c := range append(append([]boundsCase{}, widened...), untouched...) {
			got := after[c.uid]
			if wantEnd := c.endAfterRuns(t, run); got[0] != c.wantStart || got[1] != wantEnd {
				t.Errorf("run %d: %s bounds = [%s, %s], want [%s, %s]", run, c.uid, got[0], got[1], c.wantStart, wantEnd)
			}
		}
		for uid, before := range beforeBounds {
			if after[uid][2] != before[2] {
				t.Errorf("run %d: %s last_modified moved from %s to %s", run, uid, before[2], after[uid][2])
			}
			if strings.HasPrefix(uid, "elsewhere-") && after[uid] != before {
				t.Errorf("run %d: %s in the untouched calendar changed from %v to %v", run, uid, before, after[uid])
			}
		}

		repaired, untouchedCalendar := collection(repairedID), collection(untouchedID)
		// One move for the single instances, which the second run finds
		// widened, and one for the DURATIONs.
		wantMoves := int64(3 - run)
		if moves := repaired.ctag - beforeRepaired.ctag; moves != wantMoves {
			t.Errorf("run %d: the repaired calendar's CTag moved %d times, want %d", run, moves, wantMoves)
		}
		if !repaired.syncToken.After(beforeRepaired.syncToken) {
			t.Errorf("run %d: the repaired calendar's sync token stayed at %s", run, repaired.syncToken)
		}
		if repaired.lastMember.After(repaired.syncToken) {
			t.Errorf("run %d: a member is stamped %s, after the sync token %s", run, repaired.lastMember, repaired.syncToken)
		}
		if untouchedCalendar != beforeUntouched {
			t.Errorf("run %d: the untouched calendar moved from %+v to %+v", run, beforeUntouched, untouchedCalendar)
		}
		var disabled string
		if err := pool.QueryRow(`
SELECT COALESCE(string_agg(t.tgname, ', '), '')
FROM pg_trigger t
JOIN pg_class c ON c.oid = t.tgrelid
WHERE NOT t.tgisinternal
  AND c.relnamespace = current_schema()::regnamespace
  AND t.tgenabled <> 'O'`).Scan(&disabled); err != nil {
			t.Fatalf("read trigger states: %v", err)
		}
		if disabled != "" {
			t.Errorf("run %d: the upgrade leaves triggers disabled: %s", run, disabled)
		}
	}

	// Every widened row holds exactly the bounds a write of its body stores
	// now, its end moved as a DURATION's is, and every row at least those.
	after := storedBounds(t, pool)
	isWidened := map[string]bool{}
	for _, c := range widened {
		isWidened[c.uid] = true
	}
	for _, c := range append(append([]boundsCase{}, widened...), untouched...) {
		writeStart, writeUntil := recurrenceBoundsFromICal(c.body)
		if (writeStart == nil) != (after[c.uid][0] == "") {
			t.Errorf("%s: stored start %q, a write stores %v", c.uid, after[c.uid][0], writeStart)
			continue
		}
		if writeStart == nil {
			continue
		}
		start, _ := time.Parse(time.RFC3339, after[c.uid][0])
		until, _ := time.Parse(time.RFC3339, after[c.uid][1])
		if start.After(*writeStart) || until.Before(*writeUntil) {
			t.Errorf("%s: stored bounds [%s, %s] do not hold the bounds a write stores, [%s, %s]", c.uid, start, until, writeStart.UTC(), writeUntil.UTC())
		}
		if isWidened[c.uid] && (!start.Equal(*writeStart) || !until.Equal(*writeUntil) && !c.writesDuration()) {
			t.Errorf("%s: widened to [%s, %s], a write stores [%s, %s]", c.uid, start, until, writeStart.UTC(), writeUntil.UTC())
		}
	}

	masterDay, masterNextDay := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC), time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC)
	candidates, err := New(pool).Events.ListForCalendarFiltered(context.Background(), repairedID, EventFilter{Start: &masterDay, End: &masterNextDay})
	if err != nil {
		t.Fatalf("ListForCalendarFiltered: %v", err)
	}
	found := map[string]bool{}
	for _, event := range candidates {
		found[event.UID] = true
	}
	for _, c := range widened {
		if !found[c.uid] {
			t.Errorf("a range on the master's date does not find %s", c.uid)
		}
	}

	farDay, farNextDay := time.Date(2030, 6, 1, 0, 0, 0, 0, time.UTC), time.Date(2030, 6, 2, 0, 0, 0, 0, time.UTC)
	candidates, err = New(pool).Events.ListForCalendarFiltered(context.Background(), repairedID, EventFilter{Start: &farDay, End: &farNextDay})
	if err != nil {
		t.Fatalf("ListForCalendarFiltered: %v", err)
	}
	ended := map[string]bool{}
	for _, c := range untouched {
		// A one-off task has no stored end, so no range leaves it out.
		ended[c.uid] = c.wantEnd != sentinelUntil && c.uid != "due-one-off"
	}
	for _, event := range candidates {
		if ended[event.UID] {
			t.Errorf("a range long after %s ended still finds it", event.UID)
		}
	}
}

// singleInstanceBoundsStatement is the v1.3.0 statement that widens the
// bounds, exactly as the file carries it.
func singleInstanceBoundsStatement(tb testing.TB) string {
	tb.Helper()
	migration, err := os.ReadFile(filepath.Join("..", "..", "migrations", "v1.3.0.sql"))
	if err != nil {
		tb.Fatalf("read migration: %v", err)
	}
	const opening, closing = "DO $single_instance_bounds$", "$single_instance_bounds$;"
	from := strings.Index(string(migration), opening)
	to := strings.LastIndex(string(migration), closing)
	if from < 0 || to < from {
		tb.Fatal("v1.3.0.sql no longer carries the single-instance bounds statement")
	}
	return string(migration)[from : to+len(closing)]
}

// BenchmarkV130SingleInstanceBoundsBackfill runs the v1.3.0 bounds widening
// over 50,000 events in 50 calendars, 1% of them single events with an
// override stored with the override's bounds alone, and the rest one-offs,
// series, and series with overrides. Each run is rolled back. rows/op is the
// events it rewrites, which are exactly the 1%.
func BenchmarkV130SingleInstanceBoundsBackfill(b *testing.B) {
	const events, calendars, widenedEvery = 50_000, 50, 100
	ctx := context.Background()
	pool := pgtest.Open(b, "calcard_bench_bounds", pgtest.RepoPath(b, "db.sql"), 0)
	if _, err := pool.ExecContext(ctx, `
WITH seeded_user AS (
    INSERT INTO users (oauth_subject, primary_email) VALUES ('bounds-bench', 'bounds-bench@example.test') RETURNING id
)
INSERT INTO calendars (user_id, name) SELECT id, 'Bench ' || n FROM seeded_user, generate_series(1, $1) AS n`, calendars); err != nil {
		b.Fatalf("seed calendars: %v", err)
	}
	const body = `E'BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Bench//EN\r\nBEGIN:VEVENT\r\nUID:e' || n || E'\r\nDTSTART:20260310T100000Z\r\nDTEND:20260310T110000Z\r\n'
    || CASE WHEN n % 4 = 1 THEN E'RRULE:FREQ=DAILY;COUNT=3\r\n' ELSE '' END || E'SUMMARY:Event ' || n || E'\r\nEND:VEVENT\r\n'
    || CASE WHEN n % $3 = 0 OR n % 8 = 1
            THEN E'BEGIN:VEVENT\r\nUID:e' || n || E'\r\nRECURRENCE-ID:20260311T100000Z\r\nDTSTART:20260320T100000Z\r\nDTEND:20260320T110000Z\r\nEND:VEVENT\r\n' ELSE '' END
    || E'END:VCALENDAR\r\n'`
	if _, err := pool.ExecContext(ctx, `
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, dtstart, dtend, all_day, recurrence_start, recurrence_until)
SELECT (SELECT min(id) FROM calendars) + n % $2, 'e' || n, 'e' || n || '.ics', `+body+`, 'etag',
       '2026-03-10T10:00:00Z', '2026-03-10T11:00:00Z', FALSE,
       CASE WHEN n % $3 = 0 THEN '2026-03-20T10:00:00Z'::timestamptz WHEN n % 4 = 1 THEN '2026-03-10T10:00:00Z' END,
       CASE WHEN n % $3 = 0 THEN '2026-03-20T11:00:00Z'::timestamptz WHEN n % 4 = 1 THEN '2026-03-20T11:00:00Z' END
FROM generate_series(1, $1) AS n`, events, calendars, widenedEvery); err != nil {
		b.Fatalf("seed events: %v", err)
	}
	if _, err := pool.ExecContext(ctx, `ANALYZE events`); err != nil {
		b.Fatalf("analyze: %v", err)
	}
	statement := singleInstanceBoundsStatement(b)

	var widened int
	b.ResetTimer()
	for range b.N {
		tx, err := pool.BeginTx(ctx, nil)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			tx.Rollback()
			b.Fatalf("widen bounds: %v", err)
		}
		b.StopTimer()
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE xmin = pg_current_xact_id()::xid`).Scan(&widened); err != nil {
			tx.Rollback()
			b.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.StopTimer()
	if want := events / widenedEvery; widened != want {
		b.Fatalf("widened %d events, want %d", widened, want)
	}
	b.ReportMetric(float64(widened), "rows/op")
	b.ReportMetric(float64(events), "events")
}
