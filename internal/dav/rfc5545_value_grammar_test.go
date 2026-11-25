package dav

import (
	"net/http"
	"testing"
)

// assertPutRefusedAsInvalidData PUTs each body and fails the test unless the
// server answers 403 CALDAV:valid-calendar-data and stores nothing.
func assertPutRefusedAsInvalidData(t *testing.T, bodies map[string]string) {
	t.Helper()
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			h, repo := writableCalendarServer()
			rr := putCalendarObject(t, h, "refused.ics", body)
			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
			if len(repo.events) != 0 {
				t.Fatal("refused object was stored")
			}
		})
	}
}

// RFC 5545 §3.3.6: a DURATION or relative TRIGGER outside the grammar, or
// longer than the server can represent, is not valid calendar data.
func TestPutRefusesDurationsOutsideTheGrammar(t *testing.T) {
	alarm := func(trigger string) string {
		return buildCalendarObject(buildVEvent("bad-trigger", buildComponent("VALARM",
			"ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:"+trigger)))
	}
	assertPutRefusedAsInvalidData(t, map[string]string{
		"DURATION:P1H":             buildCalendarObject(buildVEvent("bad-duration", "DURATION:P1H")),
		"DURATION:PT":              buildCalendarObject(buildVEvent("bad-duration", "DURATION:PT")),
		"DURATION:P1W2D":           buildCalendarObject(buildVEvent("bad-duration", "DURATION:P1W2D")),
		"DURATION:P9999999999999W": buildCalendarObject(buildVEvent("bad-duration", "DURATION:P9999999999999W")),
		"TRIGGER:PT":               alarm("PT"),
		"TRIGGER:-PT5S10M":         alarm("-PT5S10M"),
	})
}

// RFC 5545 §3.3.4, §3.3.5 and §3.3.12: a DATE names a day of the calendar, a
// time has hours 00-23, minutes 00-59 and seconds, and a list holds at least
// one value.
func TestPutRefusesImpossibleDatesAndTimes(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"29 February of a common year": buildCalendarObject(buildVEvent("bad-date", "DTSTART;VALUE=DATE:20230229")),
		"31 April":                     buildCalendarObject(buildVEvent("bad-date", "DTSTART;VALUE=DATE:20240431")),
		"hour 24":                      buildCalendarObject(buildVEvent("bad-time", "DTSTART:20240601T240000Z")),
		"minute 60":                    buildCalendarObject(buildVEvent("bad-time", "DTSTART:20240601T106000Z")),
		"no seconds":                   buildCalendarObject(buildVEvent("bad-time", "DTSTART:20240601T1000Z")),
		"empty EXDATE":                 buildCalendarObject(buildVEvent("bad-exdate", "RRULE:FREQ=DAILY;COUNT=3", "EXDATE:")),
	})
}

// 29 February of a leap year is a day of the calendar.
func TestPutAcceptsLeapDay(t *testing.T) {
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "leap.ics", buildCalendarObject(buildVEvent("leap", "DTSTART;VALUE=DATE:20240229")))
}

// Deliberate deviation from RFC 5234 §2.3, which makes the "T" and "Z" of the
// RFC 5545 §3.3.5 grammar case-insensitive: a lowercase t or z is refused, as
// no calendar application writes one and every reader of stored data, the
// report matcher and the indexed columns included, would have to agree to
// read it.
func TestPutRefusesLowercaseDateTimeLetters(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"lowercase t and z": buildCalendarObject(buildVEvent("lowercase", "DTSTART:20240601t100000z")),
	})
}
