package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// zonedEvent is an object whose one VEVENT starts at 09:00 on 5 January 2026
// in tzid, defined by the VTIMEZONE components that precede it.
func zonedEvent(tzid string, timezones ...string) string {
	return buildCalendarObject(append(timezones, buildVEvent("zoned",
		"DTSTART;TZID="+tzid+":20260105T090000", "DURATION:PT1H"))...)
}

// Deliberate leniency within RFC 5545 §3.6.5, whose UNTIL rule binds the
// producer of an observance with a last onset: a COUNT-bounded observance
// still defines a finite set of onsets, which the expansion reads, so the
// zone is stored rather than the event lost over it.
func TestObservanceRuleBoundedByCountIsRead(t *testing.T) {
	timezone := buildComponent("VTIMEZONE", "TZID:Counted/Zone",
		buildComponent("STANDARD", "DTSTART:20201025T030000", "TZOFFSETFROM:+0200", "TZOFFSETTO:+0100",
			"RRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU;COUNT=10"),
		buildComponent("DAYLIGHT", "DTSTART:20200329T020000", "TZOFFSETFROM:+0100", "TZOFFSETTO:+0200",
			"RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU;COUNT=10"))
	body := zonedEvent("Counted/Zone", timezone)
	validated, err := ValidateCalendarObject(body, nil)
	if err != nil {
		t.Fatalf("ValidateCalendarObject: %v", err)
	}
	if want := time.Date(2026, 1, 5, 8, 0, 0, 0, time.UTC); validated.Metadata.DTStart == nil || !validated.Metadata.DTStart.Equal(want) {
		t.Errorf("DTSTART placed at %v, want %v", validated.Metadata.DTStart, want)
	}
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "counted.ics", body)
	assertStoredVerbatim(t, rr, repo, "zoned", body)
}

// Deliberate leniency within RFC 5545 §3.3.11 for the text of a submitted
// VTIMEZONE: an unescaped comma in TZNAME or COMMENT, accepted in a SUMMARY,
// is accepted there too, since neither places a time. TZID keeps the TEXT
// rules, since every reference resolves through it.
func TestTimezoneTextIsAsLenientAsComponentText(t *testing.T) {
	timezone := func(tzid, extra string) string {
		return buildComponent("VTIMEZONE", "TZID:"+tzid,
			buildComponent("STANDARD", "DTSTART:19700101T000000", "TZOFFSETFROM:+0100", "TZOFFSETTO:+0100", extra))
	}
	for _, extra := range []string{"TZNAME:GMT+1,DST", "COMMENT:a,b;c", `COMMENT:stray \x escape`} {
		t.Run(extra, func(t *testing.T) {
			body := zonedEvent("Lenient/Zone", timezone("Lenient/Zone", extra))
			h, repo := writableCalendarServer()
			rr := mustPutCalendarObject(t, h, "lenient.ics", body)
			assertStoredVerbatim(t, rr, repo, "zoned", body)
		})
	}
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "summary.ics", buildCalendarObject(buildVEvent("summary", `SUMMARY:a,b;c\x`)))
	assertPutRefusedAsInvalidData(t, map[string]string{
		"unescaped comma in TZID": zonedEvent(`"Strict, Zone"`, timezone("Strict, Zone", "TZNAME:CET")),
	})
}

// Deliberate deviation from RFC 4791 §4.1, which requires a VTIMEZONE for
// every TZID: an IANA name the host defines is accepted without one and
// completed from the host's definition (as RFC 7809 formalises), so the
// stored object complies and the ETag is withheld (§5.3.4). A name neither
// the object nor the host defines, such as a Windows zone name, is refused:
// guessing a mapping could shift the event's time. So is a "/"-prefixed
// globally unique name (RFC 5545 §3.2.19) with no definition, whose registry
// is undefined; Evolution sends the definition with one, and that is read.
func TestTimezoneReferencesResolveThroughTheObjectOrTheHost(t *testing.T) {
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "host.ics", zonedEvent("Europe/Berlin"))
	if rr.Header().Get("ETag") != "" {
		t.Error("PUT returned an ETag for an object completed with the host's VTIMEZONE")
	}
	if stored := repo.events[repo.key(1, "zoned")]; stored == nil || !strings.Contains(stored.RawICAL, "TZID:Europe/Berlin\r\n") {
		t.Fatalf("host definition not stored: %+v", stored)
	}

	for _, tzid := range []string{"W. Europe Standard Time", "/America/New_York"} {
		h, repo := writableCalendarServer()
		rr := putCalendarObject(t, h, "undefined.ics", zonedEvent(`"`+tzid+`"`))
		assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-object-resource"))
		if len(repo.events) != 0 {
			t.Fatalf("object naming undefined %q was stored", tzid)
		}
	}

	global := "/freeassociation.sourceforge.net/Tzfile/Europe/Berlin"
	h, _ = writableCalendarServer()
	mustPutCalendarObject(t, h, "evolution.ics", zonedEvent(global, westEuropeVTimezone(global)))
	want := []string{"/dav/calendars/1/evolution.ics"}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260105T073000Z", "20260105T083000Z")); !slices.Equal(got, want) {
		t.Errorf("Evolution's zone placed the event at %v, want %v", got, want)
	}
}
