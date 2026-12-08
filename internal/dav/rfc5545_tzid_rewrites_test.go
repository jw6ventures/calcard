package dav

import (
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
)

// RFC 5545 §3.2.19's MUST NOT on a TZID qualifying a DATE binds the producer:
// on a DATE the parameter places nothing, so Exchange's events carrying one
// are stored without it, whether or not the object or the host defines the
// zone it names, and with the ETag withheld (RFC 4791 §5.3.4).
func TestTZIDOnADateValueIsDropped(t *testing.T) {
	assertWriteRewrites(t, "date-tzid-host", "",
		[]string{"DTSTART;VALUE=DATE;TZID=Europe/Berlin:20260105", "DTEND;TZID=Europe/Berlin;VALUE=DATE:20260106"},
		[]string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"})
	assertWriteRewrites(t, "date-tzid-windows", "",
		[]string{`DTSTART;VALUE=DATE;TZID="W. Europe Standard Time":20260105`, "RRULE:FREQ=WEEKLY;COUNT=3",
			`EXDATE;TZID="W. Europe Standard Time";VALUE=DATE:20260112`},
		[]string{"DTSTART;VALUE=DATE:20260105", "RRULE:FREQ=WEEKLY;COUNT=3", "EXDATE;VALUE=DATE:20260112"})
	assertWriteRewrites(t, "date-tzid-utc", "",
		[]string{"DTSTART;VALUE=DATE;TZID=UTC:20260105"},
		[]string{"DTSTART;VALUE=DATE:20260105"})

	h, _ := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "date-tzid.ics", buildCalendarObject(buildVEvent("date-tzid",
		"DTSTART;VALUE=DATE;TZID=Europe/Berlin:20260105")))
	if rr.Header().Get("ETag") != "" {
		t.Error("PUT returned an ETag for an object it rewrote")
	}
}

// RFC 5545 §3.1: content lines SHOULD be folded at 75 octets, so a line the
// server rewrites is folded again rather than stored as one long line, and
// the line it replaces keeps its meaning.
func TestRewrittenLinesAreFolded(t *testing.T) {
	values := make([]string, 40)
	for i := range values {
		values[i] = "202607" + []string{"08", "15", "22", "29"}[i%4] + "T100000"
	}
	exdate := "EXDATE;TZID=UTC:" + strings.Join(values, ",")
	folded := foldedLine(exdate, "\r\n")
	raw := buildCalendarObject(buildVEvent("long-rewrite", "DTSTART;TZID=UTC:20260701T100000",
		"RRULE:FREQ=WEEKLY;COUNT=10", strings.TrimSuffix(folded, "\r\n")))
	validated, fault := validateCalendarObjectForStorage(raw, nil)
	if fault != nil {
		t.Fatalf("refused: %+v", fault)
	}
	for _, line := range strings.Split(validated.Body, "\r\n") {
		if len(line) > ical.MaxContentLineOctets {
			t.Errorf("stored line of %d octets: %q", len(line), line)
		}
	}
	wantValue := strings.Join(values, "Z,") + "Z"
	if unfolded := strings.Join(strings.Split(validated.Body, "\r\n "), ""); !strings.Contains(unfolded, "\r\nEXDATE:"+wantValue+"\r\n") {
		t.Errorf("rewritten EXDATE lost its values:\n%s", validated.Body)
	}
	assertRewriteRevalidates(t, "long-rewrite", validated)
}
