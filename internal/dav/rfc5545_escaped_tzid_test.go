package dav

import (
	"slices"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 5545 §3.8.3.1 makes the VTIMEZONE's TZID property TEXT, so §3.3.11 has
// Outlook escape the commas in "Amsterdam, Berlin, ...", while the TZID
// parameter naming it (§3.2.19) is a quoted param-value that is not escaped.
// RFC 4791 §4.1 requires the reference to resolve, so the two spellings name
// one zone.
func TestEscapedTZIDPropertyMatchesItsParameter(t *testing.T) {
	tests := []struct {
		name, property, parameter string
	}{
		{"escaped commas", `Amsterdam\, Berlin\, Bern\, Rome\, Stockholm\, Vienna`, `"Amsterdam, Berlin, Bern, Rome, Stockholm, Vienna"`},
		{"escaped semicolon", `Amsterdam\; Berlin`, `"Amsterdam; Berlin"`},
		{"quoted UTC-offset label", `(UTC+01:00) Amsterdam\, Berlin`, `"(UTC+01:00) Amsterdam, Berlin"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := buildCalendarObject(westEuropeVTimezone(tt.property), buildVEvent("outlook-zone",
				"DTSTART;TZID="+tt.parameter+":20260105T090000",
				"DTEND;TZID="+tt.parameter+":20260105T100000",
				`ATTENDEE;CN="Doe, John";DELEGATED-TO="mailto:a@example.test","mailto:b@example.test";SENT-BY="mailto:c@example.test":mailto:j@example.test`))
			validated, err := ValidateCalendarObject(body, nil)
			if err != nil {
				t.Fatalf("ValidateCalendarObject: %v", err)
			}
			if want := time.Date(2026, 1, 5, 8, 0, 0, 0, time.UTC); validated.Metadata.DTStart == nil || !validated.Metadata.DTStart.Equal(want) {
				t.Errorf("DTSTART placed at %v, want %v", validated.Metadata.DTStart, want)
			}

			h, repo := writableCalendarServer()
			rr := mustPutCalendarObject(t, h, "outlook-zone.ics", body)
			assertStoredVerbatim(t, rr, repo, "outlook-zone", body)
			want := []string{"/dav/calendars/1/outlook-zone.ics"}
			if got := calendarQueryMatches(t, h, timeRangeFilter("20260105T073000Z", "20260105T083000Z")); !slices.Equal(got, want) {
				t.Errorf("time-range over 08:00Z matched %v, want %v", got, want)
			}
			if got := calendarQueryMatches(t, h, timeRangeFilter("20260105T090000Z", "20260105T093000Z")); len(got) != 0 {
				t.Errorf("time-range over 09:00Z, past the event's end, matched %v", got)
			}
		})
	}
}

// A TZID parameter that repeats the property's backslash escape, as some
// producers write it and as objects were stored before the property was
// unescaped, names the same VTIMEZONE: the zone is defined under its TZID as
// written as well as unescaped, so the stored object is still placed by its
// own definition and can still be written, copied and moved.
func TestTZIDParameterWrittenWithThePropertysEscapeNamesItsZone(t *testing.T) {
	raw := buildCalendarObject(
		buildComponent("VTIMEZONE", `TZID:Probe\,Zone`, buildComponent("STANDARD",
			"DTSTART:19700101T000000", "TZOFFSETFROM:+0500", "TZOFFSETTO:+0500", "TZNAME:PZ")),
		buildVEvent("escaped-param", `DTSTART;TZID="Probe\,Zone":20260105T090000`, "DURATION:PT1H"))
	h, repo := writableCalendarServer()
	repo.events[repo.key(1, "escaped-param")] = &store.Event{CalendarID: 1, UID: "escaped-param", ResourceName: "escaped-param", ETag: "stored", RawICAL: raw}
	want := []string{"/dav/calendars/1/escaped-param.ics"}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260105T040000Z", "20260105T040100Z")); !slices.Equal(got, want) {
		t.Errorf("09:00 at +0500 matched %v over 04:00Z, want %v", got, want)
	}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260105T090000Z", "20260105T090100Z")); len(got) != 0 {
		t.Errorf("event read as UTC: matched %v over 09:00Z", got)
	}
	if got := freeBusyPeriods(t, h, "20260101T000000Z", "20260201T000000Z"); !slices.Equal(got, []string{"20260105T040000Z/20260105T050000Z"}) {
		t.Errorf("free-busy published %v", got)
	}
	if _, fault := validateTransferredCalendarObject(raw, nil, nil); fault != nil {
		t.Errorf("COPY/MOVE refused the stored object: %+v", fault)
	}
	validated, fault := validateCalendarObjectForStorage(raw, nil)
	if fault != nil {
		t.Fatalf("PUT refused the object: %+v", fault)
	}
	if want := time.Date(2026, 1, 5, 4, 0, 0, 0, time.UTC); validated.Analysis.Metadata.DTStart == nil || !validated.Analysis.Metadata.DTStart.Equal(want) {
		t.Errorf("indexed DTSTART = %v, want %v", validated.Analysis.Metadata.DTStart, want)
	}
}
