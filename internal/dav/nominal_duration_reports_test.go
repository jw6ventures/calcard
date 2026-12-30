package dav

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/calobject"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// newYorkAt is a date-valued property written on New York's clock.
func newYorkAt(name, value string) string {
	return name + ";TZID=America/New_York:" + value
}

func nominalEvent(properties ...string) []string {
	return componentLines("VEVENT", append([]string{"UID:instant", "DTSTAMP:20260101T000000Z"}, properties...)...)
}

// The clocks of New York go forward at 02:00 on 8 March 2026 and back at 02:00
// on 1 November. A DURATION's days and weeks keep the local time over either,
// and its hours are elapsed time (RFC 5545 §3.3.6); a UTC event's days and a
// series' length to its DTEND are elapsed time as well. Calendar-query and the
// free-busy report both place the last instance's end there.
func TestReportsCountADurationsDaysOnTheLocalClock(t *testing.T) {
	for _, tt := range []struct {
		name       string
		properties []string
		end        string
	}{
		{"a day into spring", []string{newYorkAt("DTSTART", "20260307T120000"), "DURATION:P1D"}, "20260308T160000Z"},
		{"a day into autumn", []string{newYorkAt("DTSTART", "20261031T120000"), "DURATION:P1D"}, "20261101T170000Z"},
		{"a week", []string{newYorkAt("DTSTART", "20261028T120000"), "DURATION:P1W"}, "20261104T170000Z"},
		{"the instance of 31 October", []string{newYorkAt("DTSTART", "20261030T120000"), "DURATION:P1D", "RRULE:FREQ=DAILY;COUNT=2"}, "20261101T170000Z"},
		{"a day, then two hours", []string{newYorkAt("DTSTART", "20260307T120000"), "DURATION:P1DT2H"}, "20260308T180000Z"},
		{"24 hours into spring", []string{newYorkAt("DTSTART", "20260307T120000"), "DURATION:PT24H"}, "20260308T170000Z"},
		{"24 hours into autumn", []string{newYorkAt("DTSTART", "20261031T120000"), "DURATION:PT24H"}, "20261101T160000Z"},
		{"onto a skipped time", []string{newYorkAt("DTSTART", "20260307T023000"), "DURATION:P1D"}, "20260308T073000Z"},
		{"onto a repeated time", []string{newYorkAt("DTSTART", "20261031T013000"), "DURATION:P1D"}, "20261101T053000Z"},
		{"in UTC", []string{"DTSTART:20260307T170000Z", "DURATION:P1D"}, "20260308T170000Z"},
		{"a series with a DTEND", []string{newYorkAt("DTSTART", "20261030T120000"), newYorkAt("DTEND", "20261031T120000"), "RRULE:FREQ=DAILY;COUNT=2"}, "20261101T160000Z"},
		{"an RDATE period", []string{newYorkAt("DTSTART", "20261020T120000"), "DURATION:PT1H",
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D"}, "20261101T170000Z"},
		{"a zoned RDATE period of a UTC series as long", []string{"DTSTART:20261020T160000Z", "DURATION:P1D",
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D"}, "20261101T170000Z"},
		{"a zoned RDATE period of a floating series as long", []string{"DTSTART:20261020T160000", "DURATION:P1D",
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D"}, "20261101T170000Z"},
		{"a longer zoned RDATE period of a floating series", []string{"DTSTART:20261020T160000", "DURATION:PT1H",
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D"}, "20261101T170000Z"},
		{"a zoned RDATE period of a floating series with a DTEND", []string{"DTSTART:20261020T160000", "DTEND:20261020T170000",
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D"}, "20261101T170000Z"},
		{"a zoned RDATE period of a floating series with no end", []string{"DTSTART:20261020T160000",
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D"}, "20261101T170000Z"},
		{"a UTC RDATE period of a zoned series as long", []string{newYorkAt("DTSTART", "20261020T120000"), "DURATION:P1D",
			"RDATE;VALUE=PERIOD:20261031T160000Z/P1D"}, "20261101T160000Z"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assertEndsAt(t, "", zeroLengthCalendar(nominalEvent(tt.properties...)), tt.end)
		})
	}
}

// assertEndsAt checks that the busy time of raw, read in a collection whose
// zone is timezone, ends at end in the reports that place it.
func assertEndsAt(t *testing.T, timezone, raw, end string) {
	t.Helper()
	const layout = "20060102T150405Z"
	last := mustUTC(t, end)
	assertExpandedEnd(t, timezone, raw, last)
	assertZonedQuery(t, timezone, raw, last.Add(-30*time.Minute).Format(layout), end, true)
	assertZonedQuery(t, timezone, raw, end, last.Add(30*time.Minute).Format(layout), false)

	code, body := zonedReport(t, timezone, raw, `<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav"><C:time-range start="`+
		last.AddDate(0, 0, -15).Format(layout)+`" end="`+last.AddDate(0, 0, 2).Format(layout)+`"/></C:free-busy-query>`)
	if code != 200 {
		t.Fatalf("free-busy status = %d, body %s", code, body)
	}
	periods := parsedFreeBusyPeriods(t, body)
	if len(periods) == 0 || !periods[len(periods)-1].end.Equal(last) {
		t.Errorf("busy periods = %+v, want the last to end at %s", periods, end)
	}
}

// A floating event's days are counted on the clock of the collection's zone,
// which places its start, and an all-day event's end at its midnights.
func TestReportsCountAFloatingEventsDaysInTheCollectionsZone(t *testing.T) {
	chicago := chicagoVTimezoneObject()
	for _, tt := range []struct{ name, start, duration, end string }{
		{"timed into spring", "DTSTART:20260307T120000", "P1D", "20260308T170000Z"},
		{"timed into autumn", "DTSTART:20261031T120000", "P1D", "20261101T180000Z"},
		{"all-day over the night of a change", "DTSTART;VALUE=DATE:20260307", "P1D", "20260308T060000Z"},
		{"all-day on the 23-hour day", "DTSTART;VALUE=DATE:20260308", "P1D", "20260309T050000Z"},
		{"all-day in autumn", "DTSTART;VALUE=DATE:20261031", "P1D", "20261101T050000Z"},
		{"all-day reaching into a second day", "DTSTART;VALUE=DATE:20261031", "P1DT2H", "20261102T060000Z"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assertEndsAt(t, chicago, zeroLengthCalendar(nominalEvent(tt.start, "DURATION:"+tt.duration)), tt.end)
		})
	}
}

// The hours of a floating length counting days are elapsed time as well, after
// its days, wherever the instance has the length from. A floating DTEND names
// only the first pass of a local time the zone repeats, so an end in the second
// is stated otherwise.
func TestReportsCountTheHoursOfAFloatingLengthAsElapsed(t *testing.T) {
	chicago := chicagoVTimezoneObject()
	for _, tt := range []struct{ name, start, length, end string }{
		{"hours over the spring change", "20260307T013000", "P1DT2H", "20260308T093000Z"},
		{"hours over the autumn change", "20261031T003000", "P1DT3H", "20261101T083000Z"},
		{"into a repeated hour", "20261031T003000", "P1DT1H", "20261101T063000Z"},
		{"into its second pass", "20261031T003000", "P1DT2H", "20261101T073000Z"},
		{"onto a skipped time", "20260307T023000", "P1D", "20260308T083000Z"},
	} {
		period := "RDATE;VALUE=PERIOD:" + tt.start + "/" + tt.length
		for master, properties := range map[string][]string{
			"no end":     {"DTSTART:20260301T013000", period},
			"a DTEND":    {"DTSTART:20260301T013000", "DTEND:20260301T023000", period},
			"a DURATION": {"DTSTART:20260301T013000", "DURATION:PT1H", period},
			"the same":   {"DTSTART:20260301T013000", "DURATION:" + tt.length, period},
		} {
			t.Run(tt.name+", in a series with "+master, func(t *testing.T) {
				assertEndsAt(t, chicago, zeroLengthCalendar(nominalEvent(properties...)), tt.end)
			})
		}
		t.Run(tt.name+", inherited by an override", func(t *testing.T) {
			assertEndsAt(t, chicago, zeroLengthCalendar(
				nominalEvent("DTSTART:20260225T013000", "DURATION:"+tt.length, "RRULE:FREQ=DAILY;COUNT=2"),
				nominalEvent("RECURRENCE-ID:20260226T013000", "DTSTART:"+tt.start)), tt.end)
		})
	}
}

// However a series and one of its RDATE periods are each written, expansion
// ends the period where its days, then its hours, reach on its own clock.
func TestExpansionEndsEveryPeriodWhereItsLengthReaches(t *testing.T) {
	chicago := chicagoVTimezoneObject()
	zone := reportFloatingZone("", &chicago)
	clocks := map[string]ical.LocalClock{"": newCalendarTimeRangeMatcher("", &icalNode{}, zone).LocalClock(""), "Z": ical.UTCClock}
	for _, start := range []string{"DTSTART:20260201T120000", "DTSTART:20260201T120000Z", newYorkAt("DTSTART", "20260201T120000")} {
		for _, length := range [][]string{nil, {"DURATION:PT1H"}, {"DURATION:P1D"}, {"DURATION:P1DT2H"}} {
			for _, form := range []string{"", "Z", "America/New_York"} {
				keyPart, suffix, clock := "RDATE;VALUE=PERIOD", form, clocks[form]
				if clock == nil {
					keyPart, suffix = keyPart+";TZID="+form, ""
					clock = newCalendarTimeRangeMatcher("", &icalNode{}, floatingZone{}).LocalClock(form)
				}
				for _, day := range []time.Time{time.Date(2026, 3, 7, 0, 30, 0, 0, time.UTC), time.Date(2026, 10, 31, 0, 30, 0, 0, time.UTC)} {
					for hour := range 6 {
						for _, every := range []string{"P1D", "P1DT1H", "P1DT2H", "P1DT3H"} {
							wall := day.Add(time.Duration(hour) * time.Hour)
							period := keyPart + ":" + wall.Format(floatingDateTimeLayout) + suffix + "/" + every
							duration, _ := ical.ParseDuration(every)
							raw := zeroLengthCalendar(nominalEvent(append([]string{start, period}, length...)...))
							// A floating start names only the first pass of a
							// repeated time; none of these is in the second.
							assertExpandedEnd(t, chicago, raw, duration.After(clock.Instant(wall), clock))
							if t.Failed() {
								t.Fatalf("for %s with %v and %s", start, length, period)
							}
						}
					}
				}
			}
		}
	}
}

// An override writing no end takes the DURATION of its series, days and all,
// and a RANGE=THISANDFUTURE one gives its own to every later instance.
func TestOverridesCountADurationsDaysFromEachInstance(t *testing.T) {
	inherited := zeroLengthCalendar(
		nominalEvent(newYorkAt("DTSTART", "20261020T120000"), "DURATION:P1D", "RRULE:FREQ=DAILY;COUNT=2"),
		nominalEvent(newYorkAt("RECURRENCE-ID", "20261021T120000"), newYorkAt("DTSTART", "20261031T130000")))
	thisAndFuture := zeroLengthCalendar(
		nominalEvent(newYorkAt("DTSTART", "20261029T120000"), "DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=3"),
		nominalEvent("RECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20261030T120000", newYorkAt("DTSTART", "20261030T130000"), "DURATION:P1D"))
	for name, raw := range map[string]string{"inherited": inherited, "this and future": thisAndFuture} {
		t.Run(name, func(t *testing.T) { assertEndsAt(t, "", raw, "20261101T180000Z") })
	}
}

// Expansion writes a DTSTART in UTC, where a DURATION of a day reads as 24
// hours, so it states a nominal length as the time that elapses, whether the
// instance's own content, its series or an RDATE gives it. One without days, or
// beside a start written in UTC, stays as it is.
func TestExpansionStatesTheEndANominalDurationReaches(t *testing.T) {
	const rangeStart, rangeEnd = "20261031T120000Z", "20261101T170000Z"
	extent := func(recurrenceID, start, end string) []calobject.Instance {
		return []calobject.Instance{{RecurrenceID: mustUTC(t, recurrenceID), Start: mustUTC(t, start), End: mustUTC(t, end)}}
	}
	series := func(end string) []string {
		return nominalEvent(newYorkAt("DTSTART", "20261031T120000"), end, "RRULE:FREQ=WEEKLY;COUNT=2")
	}
	for _, tt := range []struct {
		name       string
		components [][]string
		expected   expandedExtents
	}{
		{"a series", [][]string{series("DURATION:P1D")}, expandedExtents{
			wanted: []string{"DTSTART:20261031T160000Z", "DURATION:PT90000S"}, unwanted: []string{"P1D"},
			want: extent("20261031T160000Z", "20261031T160000Z", "20261101T170000Z")}},
		{"an exact series", [][]string{series("DURATION:PT24H")}, expandedExtents{
			wanted: []string{"DURATION:PT24H"},
			want:   extent("20261031T160000Z", "20261031T160000Z", "20261101T160000Z")}},
		{"a UTC series", [][]string{nominalEvent("DTSTART:20261031T160000Z", "DURATION:P1D", "RRULE:FREQ=WEEKLY;COUNT=2")}, expandedExtents{
			wanted: []string{"DURATION:P1D"},
			want:   extent("20261031T160000Z", "20261031T160000Z", "20261101T160000Z")}},
		{"an override", [][]string{series("DURATION:PT1H"),
			nominalEvent(newYorkAt("RECURRENCE-ID", "20261031T120000"), newYorkAt("DTSTART", "20261031T120000"), "DURATION:P1D")}, expandedExtents{
			wanted: []string{"DURATION:PT90000S"}, unwanted: []string{"P1D"},
			want: extent("20261031T160000Z", "20261031T160000Z", "20261101T170000Z")}},
		{"an override inheriting the length", [][]string{series("DURATION:P1D"),
			nominalEvent(newYorkAt("RECURRENCE-ID", "20261031T120000"), newYorkAt("DTSTART", "20261031T110000"))}, expandedExtents{
			wanted: []string{"DTSTART:20261031T150000Z", "DTEND:20261101T160000Z"},
			want:   extent("20261031T160000Z", "20261031T150000Z", "20261101T160000Z")}},
		{"an RDATE period", [][]string{nominalEvent(newYorkAt("DTSTART", "20261020T120000"), newYorkAt("DTEND", "20261020T130000"),
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D")}, expandedExtents{
			wanted: []string{"DTSTART:20261031T160000Z", "DTEND:20261101T170000Z"},
			want:   extent("20261031T160000Z", "20261031T160000Z", "20261101T170000Z")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assertExpandedExtents(t, zeroLengthCalendar(tt.components...), rangeStart, rangeEnd, tt.expected)
		})
	}

	t.Run("a single event", func(t *testing.T) {
		assertZonedExpansion(t, "", zeroLengthCalendar(nominalEvent(newYorkAt("DTSTART", "20261031T120000"), "DURATION:P1D")),
			rangeStart, rangeEnd, []string{"DTSTART:20261031T160000Z\r\nDURATION:PT90000S"}, []string{"P1D"})
	})
	t.Run("a floating series", func(t *testing.T) {
		assertZonedExpansion(t, chicagoVTimezoneObject(), zeroLengthCalendar(nominalEvent("DTSTART:20261031T120000", "DURATION:P1D", "RRULE:FREQ=WEEKLY;COUNT=2")),
			rangeStart, rangeEnd, []string{"DTSTART:20261031T120000\r\nDURATION:P1D"}, nil)
	})
}

// A task's effective DUE counts the days of its DURATION as an event's end does.
func TestTasksCountADurationsDaysOnTheLocalClock(t *testing.T) {
	task := func(properties ...string) string {
		return zeroLengthCalendar(componentLines("VTODO", append([]string{"UID:instant", "DTSTAMP:20260101T000000Z", "DURATION:P1D"}, properties...)...))
	}
	for name, raw := range map[string]string{
		"single":    task(newYorkAt("DTSTART", "20261031T120000")),
		"recurring": task(newYorkAt("DTSTART", "20261030T120000"), "RRULE:FREQ=DAILY;COUNT=2"),
	} {
		t.Run(name, func(t *testing.T) {
			for _, tt := range []struct {
				start, end string
				want       bool
			}{{"20261101T163000Z", "20261101T170000Z", true}, {"20261101T170001Z", "20261101T173000Z", false}} {
				if got := assertComponentInRange(t, raw, "VTODO", tt.start, tt.end, floatingZone{}); got != tt.want {
					t.Errorf("[%s, %s) matched = %v, want %v", tt.start, tt.end, got, tt.want)
				}
			}
			_, body := zeroLengthReport(t, raw, todoQuery(`<C:expand start="20261031T160000Z" end="20261101T170000Z"/>`, "", ""))
			if !strings.Contains(body, "DURATION:PT90000S") || strings.Contains(body, "P1D") {
				t.Errorf("the expanded task does not state the 25 hours it lasts:\n%s", body)
			}
		})
	}
}

// The due a task's DURATION infers answers a property time-range as its own
// would (RFC 4791 §9.9).
func TestInferredDueCountsDaysOnTheLocalClock(t *testing.T) {
	raw := zeroLengthCalendar(componentLines("VTODO", "UID:instant", "DTSTAMP:20260101T000000Z",
		newYorkAt("DTSTART", "20261030T120000"), "DURATION:P1D", "RRULE:FREQ=DAILY;COUNT=2"))
	for _, tt := range []struct {
		start, end string
		want       bool
	}{{"20261101T170000Z", "20261101T170001Z", true}, {"20261101T160000Z", "20261101T160001Z", false}} {
		query := `<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><C:filter>` +
			`<C:comp-filter name="VCALENDAR"><C:comp-filter name="VTODO"><C:prop-filter name="DUE"><C:time-range start="` + tt.start + `" end="` + tt.end +
			`"/></C:prop-filter></C:comp-filter></C:comp-filter></C:filter></C:calendar-query>`
		_, body := zeroLengthReport(t, raw, query)
		if got := strings.Contains(body, "instant.ics"); got != tt.want {
			t.Errorf("DUE in [%s, %s) = %v, want %v:\n%s", tt.start, tt.end, got, tt.want, body)
		}
	}
}

// A relative TRIGGER moves its anchor by days on the anchor's clock, then by
// elapsed time, for the instance it belongs to, and each repeat is one DURATION
// after the firing before it.
func TestAlarmsCountATriggersDaysOnTheAnchorsClock(t *testing.T) {
	marchNoon := []string{newYorkAt("DTSTART", "20260308T120000"), "DURATION:PT1H"}
	for _, tt := range []struct {
		name  string
		event []string
		alarm []string
		fires []string
	}{
		{"a day before", marchNoon, []string{"TRIGGER:-P1D"}, []string{"20260307T170000Z"}},
		{"24 hours before", marchNoon, []string{"TRIGGER:-PT24H"}, []string{"20260307T160000Z"}},
		{"a day and two hours before", []string{newYorkAt("DTSTART", "20260308T033000"), "DURATION:PT1H"},
			[]string{"TRIGGER:-P1DT2H"}, []string{"20260307T063000Z"}},
		{"a day before in UTC", []string{"DTSTART:20260308T160000Z", "DURATION:PT1H"}, []string{"TRIGGER:-P1D"}, []string{"20260307T160000Z"}},
		{"an instance of a series", []string{newYorkAt("DTSTART", "20260201T120000"), "DURATION:PT1H", "RRULE:FREQ=WEEKLY;UNTIL=20260308T160000Z"},
			[]string{"TRIGGER:-P1D"}, []string{"20260307T170000Z"}},
		{"at the end of a DURATION", []string{newYorkAt("DTSTART", "20261031T120000"), "DURATION:P1D"},
			[]string{"TRIGGER;RELATED=END:PT0S"}, []string{"20261101T170000Z"}},
		{"a day before the end", []string{newYorkAt("DTSTART", "20261030T130000"), newYorkAt("DTEND", "20261101T120000")},
			[]string{"TRIGGER;RELATED=END:-P1D"}, []string{"20261031T160000Z"}},
		{"repeating daily", []string{newYorkAt("DTSTART", "20261101T120000"), "DURATION:PT1H"},
			[]string{"TRIGGER:-P1D", "REPEAT:2", "DURATION:P1D"}, []string{"20261031T160000Z", "20261101T170000Z", "20261102T170000Z"}},
		// The firing on the skipped 02:30 falls at 03:30, which the next keeps.
		{"repeating over a skipped time", []string{newYorkAt("DTSTART", "20260307T023000"), "DURATION:PT1H"},
			[]string{"TRIGGER:PT0S", "REPEAT:2", "DURATION:P1D"}, []string{"20260307T073000Z", "20260308T073000Z", "20260309T073000Z"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			alarm := componentLines("VALARM", append([]string{"ACTION:DISPLAY", "DESCRIPTION:x"}, tt.alarm...)...)
			raw := zeroLengthCalendar(nominalEvent(append(append([]string{}, tt.event...), alarm...)...))
			for i, at := range tt.fires {
				const layout = "20060102T150405Z"
				fires := mustUTC(t, at)
				from, second := fires.Format(layout), fires.Add(time.Second).Format(layout)
				if !assertComponentInRange(t, raw, "VALARM", from, second, floatingZone{}) {
					t.Errorf("firing %d is not at %s", i, at)
				}
				if assertComponentInRange(t, raw, "VALARM", second, fires.Add(2*time.Hour).Format(layout), floatingZone{}) ||
					assertComponentInRange(t, raw, "VALARM", fires.Add(-2*time.Hour).Format(layout), from, floatingZone{}) {
					t.Errorf("an alarm fires within two hours of firing %d at %s", i, at)
				}
			}
		})
	}
}

// A REPEAT no range reaches is answered as one that never gets there, and one
// repeating for good fires years later all the same.
func TestNominalAlarmRepeatsAreBounded(t *testing.T) {
	raw := func(repeat string) string {
		return zeroLengthCalendar(nominalEvent(append([]string{newYorkAt("DTSTART", "20260101T120000"), "DURATION:PT1H"},
			componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:PT0S", "REPEAT:"+repeat, "DURATION:P1D")...)...))
	}
	if assertComponentInRange(t, raw("3"), "VALARM", "99980101T000000Z", "99980101T010000Z", floatingZone{}) {
		t.Error("an alarm firing four times in 2026 matches the year 9998")
	}
	if !assertComponentInRange(t, raw("999999999"), "VALARM", "20280101T170000Z", "20280101T170001Z", floatingZone{}) {
		t.Error("an alarm repeating daily for good does not fire two years later")
	}
}

// An alarm repeating by the day for good, on every instance of a daily series,
// is placed near the range without following each firing up to it: a stored
// event of a few hundred bytes otherwise costs a report minutes of CPU, or all
// the work it may spend on the events after it.
func TestConcurrent_NominalAlarmRepeatsOfASeriesAreAnsweredPromptly(t *testing.T) {
	alarm := componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:PT0S", "REPEAT:999999999", "DURATION:P1D")
	for rule, betweenFirings := range map[string]bool{
		// A series with no end has more instances than are tried, and one only
		// partly tried is kept.
		"RRULE:FREQ=DAILY":            true,
		"RRULE:FREQ=DAILY;COUNT=1000": false,
	} {
		t.Run(rule, func(t *testing.T) {
			event := store.Event{UID: "instant", RawICAL: zeroLengthCalendar(nominalEvent(
				append([]string{newYorkAt("DTSTART", "20000101T120000"), "DURATION:PT1H", rule}, alarm...)...))}
			for from, want := range map[string]bool{"20990101T170000Z": true, "20990101T180000Z": betweenFirings} {
				start := mustUTC(t, from)
				filter := alarmRangeFilter(timeRange{Start: from, End: start.Add(time.Second).Format("20060102T150405Z")})
				// A tenth of what one report may spend.
				pool := ical.NewRequestWork(context.Background(), reportWorkBudget/10)
				var got bool
				var err error
				requirePrompt(t, func() { got, err = matchEventFilter(event, filter, floatingZone{}, pool) })
				if err != nil {
					t.Fatal(err)
				}
				if got != want || pool.Exhausted() {
					t.Errorf("at %s: match = %v, out of work = %v; want %v within the budget", from, got, pool.Exhausted(), want)
				}
			}
		})
	}
}

// An interval of days and hours is followed firing by firing, which is charged
// at what it costs: the report's budget ends it within seconds, and the event
// is kept, as every answer cut short is.
func TestConcurrent_MixedAlarmRepeatsOfASeriesDrawOnTheRequestBudget(t *testing.T) {
	event := store.Event{UID: "instant", RawICAL: zeroLengthCalendar(nominalEvent(append(
		[]string{newYorkAt("DTSTART", "20000101T120000"), "DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=1000"},
		componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:PT0S", "REPEAT:999999999", "DURATION:P1DT1H")...)...))}
	filter := alarmRangeFilter(timeRange{Start: "20990101T180000Z", End: "20990101T180001Z"})
	pool := ical.NewRequestWork(context.Background(), reportWorkBudget)
	var got bool
	var err error
	requirePromptWithin(t, 2*time.Second, func() { got, err = matchEventFilter(event, filter, floatingZone{}, pool) })
	if err != nil || !got || !pool.Exhausted() {
		t.Errorf("match = %v, out of work = %v, error = %v; want a match on work that ran out", got, pool.Exhausted(), err)
	}
}

// Whatever zone the repeats are counted in and however it is defined, each
// firing is where counting on from the one before places it, over the local
// times the zone skips and repeats, and so are those of the alarms expansion
// splits it into.
func TestNominalAlarmFiringsFollowTheOneBefore(t *testing.T) {
	skipUnderRace(t, "steps through years of alarm firings on one goroutine")
	rules := componentLines("VTIMEZONE", append(append([]string{"TZID:Example/Shipped"},
		componentLines("DAYLIGHT", "DTSTART:19700308T020000", "RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=2SU", "TZOFFSETFROM:-0500", "TZOFFSETTO:-0400")...),
		componentLines("STANDARD", "DTSTART:19701101T020000", "RRULE:FREQ=YEARLY;BYMONTH=11;BYDAY=1SU", "TZOFFSETFROM:-0400", "TZOFFSETTO:-0500")...)...)
	raw := zeroLengthCalendar(rules, nominalEvent("DTSTART;TZID=Example/Shipped:20050101T120000"))
	root, err := parseICalendarObject(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, tzid string
		floating   floatingZone
	}{
		{"a shipped definition", "Example/Shipped", floatingZone{}},
		{"the host's", "America/New_York", floatingZone{}},
		{"changing at midnight", "America/Sao_Paulo", floatingZone{}},
		{"skipping a day", "Pacific/Apia", floatingZone{}},
		{"changing by half an hour", "Australia/Lord_Howe", floatingZone{}},
		{"the collection's definition", "", newFloatingZone(raw)},
		{"the collection's, by the host", "", floatingZone{defined: true, loc: requireZone(t, "America/New_York")}},
		{"the collection's, for an unknown name", "Example/Unknown", newFloatingZone(raw)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			matcher := newCalendarTimeRangeMatcher(raw, root, tt.floating)
			clock := matcher.LocalClock(tt.tzid)
			for every, years := range map[ical.Duration]int{{Days: 1}: 4, {Days: 2}: 4, {Days: 7}: 4, {Days: 1, Time: 2 * time.Hour}: 1} {
				for _, at := range []time.Duration{0, 90 * time.Minute, 150 * time.Minute, 12 * time.Hour} {
					trigger := clock.Instant(time.Date(2009, 1, 1, 0, 0, 0, 0, time.UTC).Add(at))
					before, chain := trigger, []time.Time{trigger}
					for index := 1; before.Before(trigger.AddDate(years, 0, 0)); index++ {
						fires := every.After(before, clock)
						matches := func(repeat int, start, end time.Time) bool {
							return matcher.nominalFiringInTimeRange(trigger, repeat, every, clock, start, end)
						}
						if !matches(index, fires, fires.Add(time.Second)) || matches(index-1, fires, fires.Add(time.Second)) ||
							matches(index+1, before.Add(time.Second), fires) {
							t.Fatalf("every %+v from %s: firing %d is not at %s alone after %s", every, trigger, index, fires, before)
						}
						before, chain = fires, append(chain, fires)
					}
					runs, ok := matcher.alarmRuns(trigger, len(chain)-1, every, clock)
					var split []time.Time
					for _, run := range runs {
						for i := range run.repeat + 1 {
							split = append(split, run.first.Add(time.Duration(i)*run.interval))
						}
					}
					if !ok || !slices.EqualFunc(split, chain, time.Time.Equal) {
						t.Fatalf("every %+v from %s: the %d runs of one interval do not fire as the alarm does", every, trigger, len(runs))
					}
				}
			}
		})
	}
}

// Expansion writes a relative TRIGGER counting days as the time that elapses to
// its firing, since the anchor beside it is written in UTC.
func TestExpansionWritesANominalTriggerAsElapsedTime(t *testing.T) {
	alarm := componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:-P1D")
	atEnd := componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:y", "TRIGGER;RELATED=END:-P1DT1H")
	event := func(properties ...string) string {
		return zeroLengthCalendar(nominalEvent(append(append(properties, alarm...), atEnd...)...))
	}
	const rangeStart, rangeEnd = "20260308T000000Z", "20260309T000000Z"
	for name, raw := range map[string]string{
		"single":    event(newYorkAt("DTSTART", "20260308T120000"), newYorkAt("DTEND", "20260308T130000")),
		"recurring": event(newYorkAt("DTSTART", "20260301T120000"), "DURATION:PT1H", "RRULE:FREQ=WEEKLY;COUNT=3"),
	} {
		t.Run(name, func(t *testing.T) {
			assertZonedExpansion(t, "", raw, rangeStart, rangeEnd, []string{"TRIGGER:-PT82800S", "TRIGGER;RELATED=END:-PT86400S"}, []string{"P1D"})
		})
	}
	t.Run("in UTC", func(t *testing.T) {
		assertZonedExpansion(t, "", event("DTSTART:20260308T160000Z", "DTEND:20260308T170000Z"), rangeStart, rangeEnd,
			[]string{"TRIGGER:-P1D", "TRIGGER;RELATED=END:-P1DT1H"}, nil)
	})
}

// assertExpandedEnd checks that the last instance expansion writes of raw ends
// at end, read in the same collection zone.
func assertExpandedEnd(t *testing.T, timezone, raw string, end time.Time) {
	t.Helper()
	zone := reportFloatingZone("", &timezone)
	expanded := expandedObject(t, raw, zone, calendarRange{Start: end.Add(-30 * time.Minute), End: end.Add(30 * time.Minute)})
	matcher := newCalendarTimeRangeMatcher("", expanded, zone)
	var last time.Time
	for _, event := range expanded.children {
		start, ok := matcher.dateValue(event, "DTSTART", noShift)
		if !ok {
			t.Fatalf("an expanded %s has no start", event.name)
		}
		if ends := matcher.eventOccurrenceEnd(event, start, noShift); ends.After(last) {
			last = ends
		}
	}
	if !last.Equal(end) {
		t.Errorf("the last expanded instance ends at %s, want %s", last, end)
	}
}

// expandedObject is raw expanded over r and read back as a client reads it.
func expandedObject(t *testing.T, raw string, zone floatingZone, r calendarRange) *icalNode {
	t.Helper()
	text, err := filterICalendarData(raw, newCalendarDataProjection(&calendarDataEl{Expand: &r}, zone))
	if err != nil {
		t.Fatal(err)
	}
	expanded, err := parseICalendarObject(text)
	if err != nil {
		t.Fatal(err)
	}
	return expanded
}

// alarmFirings is every instant the alarms of an object whose dates are all in
// UTC fire at, counted as a client counts them.
func alarmFirings(t *testing.T, object *icalNode) []time.Time {
	t.Helper()
	matcher := newCalendarTimeRangeMatcher("", object, floatingZone{})
	var firings []time.Time
	for _, component := range object.children {
		for _, alarm := range component.children {
			fires, clock, ok := matcher.alarmTriggerTime(alarm, component, noShift)
			repeat, every, valid := alarmRepeats(alarm)
			if !ok || !valid {
				t.Fatalf("unreadable alarm %+v", alarm.properties)
			}
			firings = append(firings, fires)
			for range repeat {
				fires = every.After(fires, clock)
				firings = append(firings, fires)
			}
		}
	}
	slices.SortFunc(firings, time.Time.Compare)
	return firings
}

// The repeats of an expanded alarm fire at the instants the stored alarm's do,
// though the anchor beside them is in UTC: one DURATION states a single
// interval, so an alarm whose intervals differ is written as several.
func TestExpansionKeepsTheFiringsOfARepeatingAlarm(t *testing.T) {
	newYork := requireZone(t, "America/New_York")
	for _, tt := range []struct {
		name    string
		start   time.Time
		trigger string
		repeat  int
		every   ical.Duration
		alarms  int
	}{
		{"once over the autumn change", time.Date(2026, 10, 31, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 1, ical.Duration{Days: 1}, 1},
		{"once over the spring change", time.Date(2026, 3, 7, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 1, ical.Duration{Days: 1}, 1},
		{"up to the change", time.Date(2026, 10, 30, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 1, ical.Duration{Days: 1}, 1},
		{"on past the change", time.Date(2026, 10, 29, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 5, ical.Duration{Days: 1}, 2},
		{"onto a skipped time", time.Date(2026, 3, 6, 2, 30, 0, 0, newYork), "TRIGGER:PT0S", 4, ical.Duration{Days: 1}, 1},
		{"onto a repeated time", time.Date(2026, 10, 30, 1, 30, 0, 0, newYork), "TRIGGER:PT0S", 4, ical.Duration{Days: 1}, 2},
		{"over both changes", time.Date(2026, 3, 1, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 300, ical.Duration{Days: 1}, 3},
		{"weekly", time.Date(2026, 10, 14, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 5, ical.Duration{Days: 7}, 2},
		{"by days and hours", time.Date(2026, 10, 28, 12, 0, 0, 0, newYork), "TRIGGER:PT0S", 9, ical.Duration{Days: 1, Time: 2 * time.Hour}, 2},
		{"before the start", time.Date(2026, 11, 2, 12, 0, 0, 0, newYork), "TRIGGER:-P3D", 4, ical.Duration{Days: 1}, 2},
		{"from the end", time.Date(2026, 10, 29, 12, 0, 0, 0, newYork), "TRIGGER;RELATED=END:PT0S", 5, ical.Duration{Days: 1}, 2},
		{"at a zoned time of its own", time.Date(2026, 10, 29, 12, 0, 0, 0, newYork),
			"TRIGGER;VALUE=DATE-TIME;TZID=America/New_York:20261029T120000", 5, ical.Duration{Days: 1}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			raw := zeroLengthCalendar(nominalEvent(append([]string{newYorkAt("DTSTART", tt.start.Format(floatingDateTimeLayout)), "DURATION:PT1H"},
				componentLines("VALARM", "UID:alarm", "ACTION:DISPLAY", "DESCRIPTION:x", tt.trigger,
					"REPEAT:"+strconv.Itoa(tt.repeat), "DURATION:"+ical.FormatDuration(tt.every))...)...))
			stored, err := parseICalendarObject(raw)
			if err != nil {
				t.Fatal(err)
			}
			expanded := expandedObject(t, raw, floatingZone{}, calendarRange{Start: tt.start, End: tt.start.Add(time.Hour)})
			want, got := alarmFirings(t, stored), alarmFirings(t, expanded)
			if len(want) != tt.repeat+1 || !slices.EqualFunc(got, want, time.Time.Equal) {
				t.Errorf("fires at %v, want %v", got, want)
			}
			alarms := expanded.children[0].children
			if len(alarms) != tt.alarms {
				t.Errorf("written as %d alarms, want %d", len(alarms), tt.alarms)
			}
			for i, alarm := range alarms {
				if named := alarm.count("UID") != 0; named != (i == 0) {
					t.Errorf("alarm %d carries the UID: %v; only the first may", i, named)
				}
			}
		})
	}
}

// An alarm repeating for good on every instance of a series is written as a
// bounded number of alarms, within the work and the output one resource may
// take, and still fires as often.
func TestConcurrent_ExpansionBoundsTheAlarmsARepeatIsWrittenAs(t *testing.T) {
	raw := zeroLengthCalendar(nominalEvent(append([]string{newYorkAt("DTSTART", "20260101T120000"), "DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=900"},
		componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:PT0S", "REPEAT:999999999", "DURATION:P1D")...)...))
	expand := &calendarRange{Start: mustUTC(t, "20260101T000000Z"), End: mustUTC(t, "20300101T000000Z")}
	pool := ical.NewRequestWork(context.Background(), reportWorkBudget/4)
	var text string
	var err error
	requirePromptWithin(t, 2*time.Second, func() {
		text, err = filterICalendarData(raw, newCalendarDataProjection(&calendarDataEl{Expand: expand}, floatingZone{}).withPool(pool))
	})
	if err != nil {
		t.Fatal(err)
	}
	expanded, err := parseICalendarObject(text)
	if err != nil {
		t.Fatal(err)
	}
	if len(expanded.children) != 900 {
		t.Fatalf("%d instances, want 900", len(expanded.children))
	}
	alarms := expanded.children[0].children
	firings := 0
	for _, alarm := range alarms {
		repeat, _, _ := alarmRepeats(alarm)
		firings += repeat + 1
	}
	if len(alarms) > maxAlarmRuns || firings != 1_000_000_000 {
		t.Errorf("%d alarms firing %d times, want at most %d firing 1000000000 times", len(alarms), firings, maxAlarmRuns)
	}
}

// A stored FREEBUSY period stated by a duration ends by it on its start's clock.
func TestStoredFreeBusyPeriodsCountDaysOnTheLocalClock(t *testing.T) {
	for property, end := range map[string]string{
		"FREEBUSY;TZID=America/New_York:20261031T120000/P1D": "20261101T170000Z",
		"FREEBUSY:20261031T160000Z/P1D":                      "20261101T160000Z",
	} {
		raw := zeroLengthCalendar(componentLines("VFREEBUSY", "UID:instant", "DTSTAMP:20260101T000000Z", property))
		root, err := parseICalendarObject(raw)
		if err != nil {
			t.Fatal(err)
		}
		periods := freeBusyStoredPeriods(newCalendarTimeRangeMatcher(raw, root, floatingZone{}), root.children[0],
			mustUTC(t, "20261031T000000Z"), mustUTC(t, "20261103T000000Z"))
		if len(periods) != 1 || !periods[0].end.Equal(mustUTC(t, end)) {
			t.Errorf("%s: periods = %+v, want one ending at %s", property, periods, end)
		}
	}
}

// §9.6.6 keeps an override whose instance would have been in the range had it
// not been overridden, which a DURATION's days place as they do the instance.
func TestLimitRecurrenceSetPlacesTheOriginalInstanceByItsDays(t *testing.T) {
	raw := zeroLengthCalendar(
		nominalEvent(newYorkAt("DTSTART", "20261030T120000"), "DURATION:P1D", "RRULE:FREQ=DAILY;COUNT=2"),
		nominalEvent(newYorkAt("RECURRENCE-ID", "20261031T120000"), newYorkAt("DTSTART", "20261210T120000"), "DURATION:PT1H", "SUMMARY:Moved"))
	for _, tt := range []struct {
		start, end string
		want       bool
	}{{"20261101T163000Z", "20261101T170000Z", true}, {"20261101T170000Z", "20261101T173000Z", false}} {
		got, err := filterICalendarData(raw, newCalendarDataProjection(
			&calendarDataEl{LimitRecurrenceSet: &calendarRange{Start: mustUTC(t, tt.start), End: mustUTC(t, tt.end)}}, floatingZone{}))
		if err != nil {
			t.Fatal(err)
		}
		if kept := strings.Contains(got, "SUMMARY:Moved"); kept != tt.want {
			t.Errorf("[%s, %s) kept the override = %v, want %v", tt.start, tt.end, kept, tt.want)
		}
	}
}

// A stored duration spelled outside the grammar is rewritten with the days and
// the time it was read as: hours never become a day, nor a day hours.
func TestCanonicalDurationKeepsDaysAndTimeApart(t *testing.T) {
	for value, want := range map[string]string{
		"P24H":   "PT24H",
		"P2H1D":  "P1DT2H",
		"P168H":  "PT168H",
		"P1W1D":  "P8D",
		"P1W7D":  "P2W",
		"-P36H":  "-PT36H",
		"PT1D":   "P1D",
		"P1DT2H": "P1DT2H",
	} {
		for _, line := range []string{"DURATION:", "TRIGGER:", "RDATE;VALUE=PERIOD:20260101T000000Z/"} {
			if got := canonicalLegacyLines(line + value + "\r\n"); got != line+want+"\r\n" {
				t.Errorf("%s%s is rewritten as %q, want %s%s", line, value, got, line, want)
			}
		}
	}
}
