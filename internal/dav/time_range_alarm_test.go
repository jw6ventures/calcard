package dav

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/worktime"
)

// manyAlarmSeries is a daily event whose alarms each fire 450 days before
// their occurrence, so hundreds of its instances are candidates for any range.
func manyAlarmSeries(alarms int) string {
	lines := []string{"VERSION:2.0", "PRODID:-//Test//EN", "BEGIN:VEVENT", "UID:alarms", "DTSTAMP:20240101T000000Z",
		"DTSTART:20240101T100000Z", "DTEND:20240101T110000Z", "RRULE:FREQ=DAILY"}
	alarm := componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:-P450D")
	lines = append(lines, slices.Repeat(alarm, alarms)...)
	return wrapCalendar(append(lines, "END:VEVENT")...)
}

// betweenAlarms is a minute no alarm of manyAlarmSeries fires in.
var betweenAlarms = timeRange{Start: "20260601T120000Z", End: "20260601T120100Z"}

func alarmRangeFilter(tr timeRange) *calFilter {
	return &calFilter{CompFilter: compFilter{Name: "VCALENDAR", CompFilter: []compFilter{{
		Name: "VEVENT", CompFilter: []compFilter{{Name: "VALARM", TimeRange: &tr}},
	}}}}
}

// Each alarm is tested against every instance, so the work grows with their
// number. It must not grow with its square, as it does when testing one alarm
// copies all the others. Allocations are counted rather than time, which would
// depend on the machine.
func TestAlarmTimeRangeWorkIsLinearInTheAlarms(t *testing.T) {
	allocations := func(alarms int) float64 {
		event := store.Event{UID: "alarms", RawICAL: manyAlarmSeries(alarms)}
		return testing.AllocsPerRun(1, func() {
			if filterMatches(t, event, alarmRangeFilter(betweenAlarms), floatingZone{}) {
				t.Fatal("an alarm matched a minute none fires in")
			}
		})
	}
	few, many := allocations(10), allocations(40)
	if many > 6*few {
		t.Errorf("40 alarms took %.0f allocations and 10 took %.0f, want about four times as many", many, few)
	}
}

// matcherCarrying is a matcher over manyAlarmSeries(1) whose event also carries
// extra before its DTSTART. The text its recurrence set is read from does not,
// so only what is done with the parsed component can differ.
func matcherCarrying(t *testing.T, extra []string) calendarTimeRangeMatcher {
	t.Helper()
	raw := manyAlarmSeries(1)
	carrying := strings.Replace(raw, "DTSTART:", strings.Join(append(extra, "DTSTART:"), "\r\n"), 1)
	root, err := parseICalendarObject(carrying)
	if err != nil {
		t.Fatal(err)
	}
	return newCalendarTimeRangeMatcher(raw, root, floatingZone{})
}

// What a time-range test copies for an instance is the same however many
// alarms the event carries, and however often it repeats a property the tests
// read, which nothing refuses when it is stored.
func TestInstanceCopiesDoNotGrowWithTheComponent(t *testing.T) {
	filters := map[string]*calFilter{
		"alarm range": alarmRangeFilter(betweenAlarms),
		// An occurrence runs through this range and ends after it.
		"DTEND range": {CompFilter: compFilter{Name: "VCALENDAR", CompFilter: []compFilter{{
			Name: "VEVENT", PropFilter: []propFilter{{Name: "DTEND", TimeRange: &timeRange{Start: "20240601T100000Z", End: "20240601T103000Z"}}},
		}}}},
	}
	carried := map[string][]string{
		"attached components": slices.Repeat(componentLines("X-NOTE", "SUMMARY:x"), 200),
		"repeated CREATED":    slices.Repeat([]string{"CREATED:20240101T000000Z"}, 200),
		"repeated COMPLETED":  slices.Repeat([]string{"COMPLETED:20240101T000000Z"}, 200),
	}
	for filterName, filter := range filters {
		allocations := func(extra []string) float64 {
			matcher := matcherCarrying(t, extra)
			return testing.AllocsPerRun(1, func() {
				if matcherMatchesFilter(matcher, filter) {
					t.Fatalf("%s matched a range nothing falls in", filterName)
				}
			})
		}
		plain := allocations(nil)
		for name, extra := range carried {
			// One property of each name is still copied for every instance.
			if carrying := allocations(extra); carrying > 2*plain {
				t.Errorf("%s: %s took %.0f allocations and none took %.0f, want no growth with their number", filterName, name, carrying, plain)
			}
		}
	}
}

// Finding an instance's dates does not walk past every other line of the
// component each time.
func TestInstanceReadingsDoNotScanTheComponent(t *testing.T) {
	skipUnderRace(t, "times are compared without the race detector, which multiplies every run")
	skipShort(t, "timing comparison skipped in -short mode")
	filter := alarmRangeFilter(betweenAlarms)
	plain, carrying := matcherCarrying(t, nil), matcherCarrying(t, slices.Repeat([]string{"COMMENT:x"}, 50_000))
	plainBest, carryingBest := time.Hour, time.Hour
	for range linearScalingRuns {
		started := time.Now()
		matcherMatchesFilter(plain, filter)
		plainBest = min(plainBest, time.Since(started))
		started = time.Now()
		matcherMatchesFilter(carrying, filter)
		carryingBest = min(carryingBest, time.Since(started))
	}
	t.Logf("no comments took %v, 50,000 took %v", plainBest, carryingBest)
	if carryingBest > 5*plainBest {
		t.Errorf("50,000 comments took %v and none took %v, want about the same", carryingBest, plainBest)
	}
}

// A single resource of twenty thousand alarms cannot carry a REPORT past its
// deadline: the work stops inside the resource, not only between resources.
func TestManyAlarmsCannotOverrunTheReportDeadline(t *testing.T) {
	// Well under the second the whole work takes on a fast machine, so the
	// deadline is what stops it.
	const timeout = 250 * time.Millisecond
	raw := manyAlarmSeries(20_000)
	alarmRange := `<C:time-range start="` + betweenAlarms.Start + `" end="` + betweenAlarms.End + `"/>`
	for _, test := range []struct{ name, body string }{
		{"VALARM time-range", queryHead + `<D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"><C:comp-filter name="VALARM">` +
			alarmRange + `</C:comp-filter></C:comp-filter></C:comp-filter></C:filter></C:calendar-query>`},
		{"expand declining the alarms", queryHead + `<C:calendar-data><C:comp name="VCALENDAR"><C:comp name="VEVENT"><C:prop name="UID"/></C:comp></C:comp>` +
			`<C:expand start="20240101T000000Z" end="20260601T000000Z"/></C:calendar-data></D:prop><C:filter><C:comp-filter name="VCALENDAR"/></C:filter></C:calendar-query>`},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := reportTimeoutServer(timeout, map[string]*store.Event{
				"1:alarms": {ID: 1, CalendarID: 1, UID: "alarms", ResourceName: "alarms", ETag: "e", RawICAL: raw},
			})
			rr, elapsed := reportOver(t, h, test.body)
			if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "number-of-matches-within-limits") {
				t.Errorf("answered %d %.200s, want the 403 of a report stopped by its deadline", rr.Code, rr.Body.String())
			}
			if !raceDetectorEnabled {
				if limit := worktime.Limit(t, 2*time.Second); elapsed > limit {
					t.Errorf("took %v with a %v deadline, want it within %v", elapsed, timeout, limit)
				}
			}
		})
	}
}

// The alarms draw on the request's work budget, so they are bounded without a
// deadline too, and a resource whose judgment the budget cut short is kept.
func TestManyAlarmsDrawOnTheRequestBudget(t *testing.T) {
	skipUnderRace(t, "spends a whole report's budget on one goroutine")
	event := store.Event{UID: "alarms", RawICAL: manyAlarmSeries(100)}
	filter := alarmRangeFilter(betweenAlarms)

	whole := ical.NewRequestWork(t.Context(), reportWorkBudget)
	if kept, err := calendarFilterKeeps(event, filter, floatingZone{}, whole); err != nil || kept || whole.Exhausted() {
		t.Fatalf("on a report's budget: kept %v, err %v, exhausted %v; want the event judged and left out", kept, err, whole.Exhausted())
	}
	short := ical.NewRequestWork(t.Context(), 3_000_000)
	if kept, err := calendarFilterKeeps(event, filter, floatingZone{}, short); err != nil || !kept || !short.Exhausted() {
		t.Fatalf("on a short budget: kept %v, err %v, exhausted %v; want the event kept unjudged", kept, err, short.Exhausted())
	}
}

// An alarm fires REPEAT further times however many that is, and at no instant
// between or after them.
func TestAlarmRepeatsAreAllConsidered(t *testing.T) {
	alarm := func(repeat int, every string) string {
		return wrapCalendar(append(append([]string{"BEGIN:VEVENT", "UID:repeat", "DTSTART:20240601T000000Z", "DTEND:20240601T010000Z"},
			componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:PT0S", "REPEAT:"+strconv.Itoa(repeat), "DURATION:"+every)...),
			"END:VEVENT")...)
	}
	start := mustUTC(t, "20240601T000000Z")
	at := func(d time.Duration) string { return start.Add(d).Format(utcDateTimeLayout) }
	const every = 5 * time.Minute
	for _, test := range []struct {
		name       string
		raw        string
		start, end string
		want       bool
	}{
		{"first trigger", alarm(2000, "PT5M"), at(0), at(time.Second), true},
		{"before the first trigger", alarm(2000, "PT5M"), at(-time.Hour), at(0), false},
		{"repeat 1000", alarm(2000, "PT5M"), at(1000 * every), at(1000*every + time.Second), true},
		{"repeat 1001", alarm(2000, "PT5M"), at(1001 * every), at(1001*every + time.Second), true},
		{"last repeat", alarm(2000, "PT5M"), at(2000 * every), at(2000*every + time.Second), true},
		{"just after the last repeat", alarm(2000, "PT5M"), at(2000*every + time.Second), at(2001*every + time.Second), false},
		{"between two repeats", alarm(2000, "PT5M"), at(1500*every + time.Second), at(1501 * every), false},
		{"range holding a repeat", alarm(2000, "PT5M"), at(1500*every + time.Second), at(1501*every + time.Second), true},
		{"open start", alarm(2000, "PT5M"), "", at(time.Second), true},
		{"open end", alarm(2000, "PT5M"), at(2000 * every), "", true},
		{"centuries of repeats", alarm(200_000, "P1D"), "24240601T000000Z", "24240601T000001Z", true},
		{"between centuries of repeats", alarm(200_000, "P1D"), "24240601T000001Z", "24240602T000000Z", false},
		// A count of seconds past what a time.Duration holds, which wraps to
		// less than one of them.
		{"overflowing interval", alarm(2000, "PT20211507185753197S"), at(time.Hour), at(2 * time.Hour), false},
		{"largest count", alarm(2147483647, "P1D"), "99980601T000000Z", "99980601T000001Z", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := assertComponentInRange(t, test.raw, "VALARM", test.start, test.end, floatingZone{}); got != test.want {
				t.Errorf("[%s, %s) matched = %v, want %v", test.start, test.end, got, test.want)
			}
		})
	}
}

// The end a DURATION beside a DATE start gives is the midnight that many dates
// on, as the same event spelling its DTEND or DUE has it, on the 23- and
// 25-hour days a zone's transitions make as well as any other.
func TestInferredAllDayEndIsTheWrittenOneAcrossATransition(t *testing.T) {
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	zone := floatingZone{defined: true, loc: newYork}
	days := []struct{ name, start, end string }{
		{"spring forward", "20240310", "20240311"},
		{"fall back", "20241103", "20241104"},
		{"ordinary day", "20240601", "20240602"},
	}
	for component, property := range inferredTimeRangeProperties {
		for _, day := range days {
			for _, rrule := range []string{"", "RRULE:FREQ=DAILY;COUNT=1", "RRULE:FREQ=WEEKLY;COUNT=60"} {
				t.Run(fmt.Sprintf("%s/%s/%s", component, day.name, rrule), func(t *testing.T) {
					object := func(end string) store.Event {
						lines := []string{"UID:day", "DTSTART;VALUE=DATE:" + day.start, end}
						if rrule != "" {
							lines = append(lines, rrule)
						}
						return store.Event{UID: "day", RawICAL: wrapCalendar(componentLines(component, lines...)...)}
					}
					inferred, written := object("DURATION:P1D"), object(property+";VALUE=DATE:"+day.end)
					midnight, err := time.ParseInLocation(ical.DateLayout, day.end, newYork)
					if err != nil {
						t.Fatal(err)
					}
					for _, offset := range []time.Duration{-time.Hour, 0, time.Hour} {
						at := midnight.Add(offset).UTC()
						want := offset == 0
						for _, name := range []string{property, strings.ToLower(property)} {
							filter := &calFilter{CompFilter: compFilter{Name: "VCALENDAR", CompFilter: []compFilter{{
								Name: component, PropFilter: []propFilter{{Name: name, TimeRange: &timeRange{
									Start: at.Format(utcDateTimeLayout), End: at.Add(time.Second).Format(utcDateTimeLayout),
								}}},
							}}}}
							if got := filterMatches(t, written, filter, zone); got != want {
								t.Errorf("written %s at midnight%+v matched = %v, want %v", name, offset, got, want)
							}
							if got := filterMatches(t, inferred, filter, zone); got != want {
								t.Errorf("inferred %s at midnight%+v matched = %v, want %v", name, offset, got, want)
							}
						}
					}
				})
			}
		}
	}
}

// An alarm related to the end of an all-day task written with a DURATION fires
// at the midnight its dates end on, recurring or not.
func TestAlarmAtTheEndOfAnAllDayTaskCountsDates(t *testing.T) {
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for _, rrule := range []string{"", "RRULE:FREQ=DAILY;COUNT=2"} {
		lines := []string{"BEGIN:VTODO", "UID:day", "DTSTART;VALUE=DATE:20240310", "DURATION:P1D"}
		if rrule != "" {
			lines = append(lines, rrule)
		}
		lines = append(lines, componentLines("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER;RELATED=END:PT0S")...)
		raw := wrapCalendar(append(lines, "END:VTODO")...)
		for start, want := range map[string]bool{"20240311T040000Z": true, "20240311T050000Z": false} {
			end := strings.Replace(start, "0000Z", "0001Z", 1)
			if got := assertComponentInRange(t, raw, "VALARM", start, end, floatingZone{defined: true, loc: newYork}); got != want {
				t.Errorf("%q: alarm at %s matched = %v, want %v", rrule, start, got, want)
			}
		}
	}
}
