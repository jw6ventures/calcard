package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// A fold that splits a character is moved to the boundary before that
// character, so the refolded body is exactly as long as the submitted one and
// unfolds to the same content lines.
func TestRefoldingAtCharactersKeepsTheLength(t *testing.T) {
	for _, raw := range []string{
		"SUMMARY:caf\xc3\r\n \xa9 au lait\r\n",
		"NOTE:a\xe2\x82\r\n \xac\r\n\tb\xf0\x9f\r\n \x98\x80c\r\n",
		"X-A:\xe2\r\n \x82\r\n \xac end\n",
		"X-B:ok\r\nX-C:\xc3\r\n \xa9",
	} {
		got := refoldedAtCharacters(raw)
		if len(got) != len(raw) || !utf8.ValidString(got) {
			t.Errorf("refoldedAtCharacters(%q) = %q, want %d octets of UTF-8", raw, got, len(raw))
		}
		if want, unfolded := ical.UnfoldLines(raw), ical.UnfoldLines(got); !slices.Equal(want, unfolded) {
			t.Errorf("refolded %q unfolds to %q, want %q", raw, unfolded, want)
		}
	}
}

// RFC 4791 §5.3.2.1 holds a stored object to CALDAV:max-resource-size, and a
// server rewrite must not push one past it, or COPY and MOVE would refuse the
// object the PUT stored: neither the refold of a line folded inside a
// character nor the fold of a rewritten TZID line may grow a body at the limit
// past it.
func TestServerRewritesKeepTheBodyWithinTheSizeLimit(t *testing.T) {
	skipUnderRace(t, "rewrites bodies of the largest size accepted on one goroutine")
	head := strings.Repeat("a", 5_150_000)
	values := strings.TrimSuffix(strings.Repeat("20260106T090000,", 650_000), ",")
	tests := map[string]string{
		"fold inside a character": buildCalendarObject(buildVEvent("big", "DESCRIPTION:"+head+"caf\xc3\r\n \xa9"+head)),
		"TZID trim of a long line": buildCalendarObject(buildVEvent("big", "DTSTART;TZID=Europe/Berlin:20260105T090000",
			`EXDATE;TZID=" Europe/Berlin ":`+values)),
		"TZID dropped from a long DATE list": buildCalendarObject(buildVEvent("big", "DTSTART;VALUE=DATE:20260105",
			"EXDATE;VALUE=DATE;TZID=Europe/Berlin:"+strings.TrimSuffix(strings.Repeat("20260106,", 1_160_000), ","))),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			if int64(len(body)) > maxDAVBodyBytes {
				t.Fatalf("fixture of %d octets is over the limit", len(body))
			}
			h, repo := writableCalendarServer()
			mustPutCalendarObject(t, h, "big.ics", body)
			stored := repo.events[repo.key(1, "big")]
			if stored == nil || int64(len(stored.RawICAL)) > maxDAVBodyBytes {
				t.Fatalf("stored body is over the %d-octet limit", maxDAVBodyBytes)
			}
			if _, fault := validateTransferredCalendarObject(stored.RawICAL, nil, nil); fault != nil {
				t.Errorf("COPY/MOVE refused the stored object: %+v", fault)
			}
		})
	}
}

// RFC 6352 §6.3.2.1 CARDDAV:max-resource-size holds for a card the server
// refolded as for one stored as sent.
func TestVCardRefoldKeepsTheBodyWithinTheSizeLimit(t *testing.T) {
	head := strings.Repeat("a", 5_150_000)
	body := buildVCard("4.0", "UID:big", "FN:Big", "NOTE:"+head+"caf\xc3\r\n \xa9"+head)
	h := addressBookServer(0, nil)
	rr := serve(h, &store.User{ID: 1}, newAddressBookPutRequest("/dav/addressbooks/5/big.vcf", strings.NewReader(body)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT = %d, want 201", rr.Code)
	}
	if stored := storedContact(h, "big"); stored == nil || len(stored.RawVCard) != len(body) || !utf8.ValidString(stored.RawVCard) {
		t.Fatalf("stored card is not the submitted length of UTF-8")
	}
}
