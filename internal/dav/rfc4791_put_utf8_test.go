package dav

import (
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
)

// invalidUTF8Summaries are SUMMARY values whose octets are not UTF-8: a
// Latin-1 é, a lone continuation octet, an overlong encoding, a CESU-8
// surrogate, and a four-octet sequence the line ends inside.
var invalidUTF8Summaries = map[string]string{
	"Latin-1 octet":         "Ren\xe9",
	"lone continuation":     "a\x80b",
	"overlong encoding":     "a\xc0\xafb",
	"CESU-8 surrogate":      "a\xed\xa0\x80b",
	"truncated four octets": "a\xf0\x9f\x98",
}

// RFC 5545 §3.1.4 and §6 make iCalendar UTF-8, and RFC 4791 §5.3.2.1 makes a
// body that is not valid for its media type a CALDAV:valid-calendar-data
// failure. PostgreSQL TEXT holds neither invalid UTF-8 nor a NUL.
func TestCalendarPutRefusesOctetsThatAreNotUTF8(t *testing.T) {
	cases := map[string]string{"NUL in a value": "a\x00b"}
	for name, summary := range invalidUTF8Summaries {
		cases[name] = summary
	}
	for name, summary := range cases {
		t.Run(name, func(t *testing.T) {
			body := buildCalendarObject(buildVEvent("bad-octets", "SUMMARY:"+summary))
			h, repo := writableCalendarServer()
			rr := putCalendarObject(t, h, "bad-octets.ics", body)
			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
			if len(repo.events) != 0 {
				t.Fatalf("refused object was stored")
			}
			if _, err := ValidateCalendarObject(body, nil); err == nil {
				t.Fatalf("ValidateCalendarObject accepted %q", summary)
			}
		})
	}
}

// RFC 5545 §3.1 has a reader unfold a line so as to restore the sequence a
// fold split, so a fold between the two octets of é is valid iCalendar. Its
// folded octets are not UTF-8, so the server moves the fold to the boundary
// before the character and, having changed the octets, withholds the ETag
// (RFC 4791 §5.3.4).
func TestCalendarPutRefoldsALineFoldedInsideACharacter(t *testing.T) {
	body := buildCalendarObject(buildVEvent("split-fold", "SUMMARY:caf\xc3\r\n \xa9 au lait"))
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "split-fold.ics", body)
	if etag := rr.Header().Get("ETag"); etag != "" {
		t.Errorf("PUT returned ETag %s for an object it refolded", etag)
	}
	stored := repo.events[repo.key(1, "split-fold")]
	if stored == nil {
		t.Fatal("object was not stored")
	}
	if !utf8.ValidString(stored.RawICAL) {
		t.Fatalf("stored body is not UTF-8: %q", stored.RawICAL)
	}
	if !strings.Contains(stored.RawICAL, "SUMMARY:caf\r\n é au lait\r\n") {
		t.Errorf("stored body lost the summary: %q", stored.RawICAL)
	}
	if strings.Replace(stored.RawICAL, "SUMMARY:caf\r\n é au lait\r\n", "", 1) != strings.Replace(body, "SUMMARY:caf\xc3\r\n \xa9 au lait\r\n", "", 1) {
		t.Errorf("refold changed more than the split line:\n%q", stored.RawICAL)
	}
	get := serveDirect(h.Get, &store.User{ID: 1}, newDAVRequest(http.MethodGet, "/dav/calendars/1/split-fold.ics", nil, nil))
	if get.Code != http.StatusOK || get.Body.String() != stored.RawICAL {
		t.Errorf("GET = %d %q, want 200 with the stored UTF-8 body", get.Code, get.Body.String())
	}
	validated, err := ValidateCalendarObject(body, nil)
	if err != nil {
		t.Fatalf("ValidateCalendarObject: %v", err)
	}
	if got := validated.Metadata.Summary; got == nil || *got != "café au lait" {
		t.Errorf("Summary = %v, want %q", got, "café au lait")
	}
}

// RFC 5545 §3.1.4 makes UTF-8 the iCalendar charset and §6 has applications
// accept US-ASCII too; a body labelled with any other charset is not one
// CALDAV:supported-calendar-data lists (RFC 4791 §5.3.2.1).
func TestCalendarPutRefusesAnUnsupportedCharset(t *testing.T) {
	tests := []struct {
		contentType string
		summary     string
		want        int
	}{
		{"text/calendar; charset=iso-8859-1", "Caf\xe9", http.StatusForbidden},
		{"text/calendar; charset=windows-1252", "Cafe", http.StatusForbidden},
		{"text/calendar; charset=us-ascii", "Cafe", http.StatusCreated},
		{`text/calendar; charset="UTF-8"`, "Café", http.StatusCreated},
	}
	for _, tt := range tests {
		t.Run(tt.contentType, func(t *testing.T) {
			h, repo := writableCalendarServer()
			req := newCalendarPutRequest("/dav/calendars/1/charset.ics",
				strings.NewReader(buildCalendarObject(buildVEvent("charset", "SUMMARY:"+tt.summary))))
			req.Header.Set("Content-Type", tt.contentType)
			rr := serveDirect(h.Put, &store.User{ID: 1}, req)
			if tt.want != http.StatusCreated {
				assertErrorConditions(t, rr, tt.want, calQN("supported-calendar-data"))
				if len(repo.events) != 0 {
					t.Fatal("refused object was stored")
				}
				return
			}
			if rr.Code != tt.want {
				t.Fatalf("PUT = %d, want %d; body: %s", rr.Code, tt.want, rr.Body.String())
			}
		})
	}
}
