package dav

import (
	"bytes"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4791 §7.3 has a calendar-query's CALDAV:timezone place floating times,
// and its VTIMEZONE's TZID property is TEXT (RFC 5545 §3.8.3.1), so a TZID
// Outlook escaped still names the definition it heads.
func TestQueryTimezoneWithAnEscapedTZIDPlacesFloatingTimes(t *testing.T) {
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "floating.ics", buildCalendarObject(buildVEvent("floating",
		"DTSTART:20260105T090000", "DURATION:PT1H")))
	var timezone bytes.Buffer
	if err := xml.EscapeText(&timezone, []byte(buildCalendarObject(westEuropeVTimezone(`Amsterdam\, Berlin`)))); err != nil {
		t.Fatal(err)
	}
	query := func(start, end string) []string {
		req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(calendarQueryBody(
			`<D:prop><D:getetag/></D:prop><C:filter>`+timeRangeFilter(start, end)+`</C:filter><C:timezone>`+timezone.String()+`</C:timezone>`)))
		req.Header.Set("Depth", "1")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1})))
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("calendar-query = %d, want 207; body: %s", rr.Code, rr.Body.String())
		}
		var hrefs []string
		for _, response := range decodeMultistatus(t, rr).Responses {
			hrefs = append(hrefs, response.Hrefs...)
		}
		return hrefs
	}
	if got, want := query("20260105T073000Z", "20260105T083000Z"), []string{"/dav/calendars/1/floating.ics"}; !slices.Equal(got, want) {
		t.Errorf("09:00 Central European time matched %v over 08:00Z, want %v", got, want)
	}
	if got := query("20260105T091500Z", "20260105T094500Z"); len(got) != 0 {
		t.Errorf("event read as UTC: matched %v over 09:15Z", got)
	}
}
