package dav

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// splitCharacterLine is a content line named name, folded into full 75-octet
// physical lines, whose first fold falls before the last octet of char, and
// whose following continuations number continuations, each a full 75 octets.
func splitCharacterLine(name, char string, continuations int) string {
	split := len(char) - 1
	first := name + ":" + strings.Repeat("a", ical.MaxContentLineOctets-len(name)-1-split) + char[:split]
	lines := []string{first, " " + char[split:] + strings.Repeat("b", ical.MaxContentLineOctets-2)}
	for range continuations - 1 {
		lines = append(lines, " "+strings.Repeat("c", ical.MaxContentLineOctets-1))
	}
	return strings.Join(lines, "\r\n")
}

// splitCharacters are characters of two, three and four octets.
var splitCharacters = map[string]string{"2-octet é": "é", "3-octet €": "€", "4-octet 😀": "😀"}

// assertFoldedWithinTheLineLimit fails the test unless stored is UTF-8 whose
// every physical line is at most 75 octets (RFC 5545 §3.1, RFC 6350 §3.2) and
// which unfolds to the content lines of submitted.
func assertFoldedWithinTheLineLimit(t *testing.T, stored, submitted string) {
	t.Helper()
	if !utf8.ValidString(stored) {
		t.Fatalf("stored body is not UTF-8: %q", stored)
	}
	for _, line := range strings.Split(stored, "\r\n") {
		if len(line) > ical.MaxContentLineOctets {
			t.Errorf("stored a %d-octet line: %q", len(line), line)
		}
	}
	if !slices.Equal(ical.UnfoldLines(stored), ical.UnfoldLines(submitted)) {
		t.Errorf("stored body unfolds differently:\n%q\nsubmitted\n%q", stored, submitted)
	}
}

// RFC 5545 §3.1: a line SHOULD NOT be longer than 75 octets. Moving a fold
// off the character it splits lengthens the continuation after it, so a full
// continuation, and any full one after it, is folded again at a character
// boundary; the changed octets cost the strong ETag (RFC 4791 §5.3.4).
func TestCalendarRefoldKeepsEveryLineWithinSeventyFiveOctets(t *testing.T) {
	for name, char := range splitCharacters {
		for _, continuations := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/%d continuations", name, continuations), func(t *testing.T) {
				body := buildCalendarObject(buildVEvent("refold", splitCharacterLine("DESCRIPTION", char, continuations)))
				h, repo := writableCalendarServer()
				rr := mustPutCalendarObject(t, h, "refold.ics", body)
				if rr.Header().Get("ETag") != "" {
					t.Error("PUT returned an ETag for an object it refolded")
				}
				assertFoldedWithinTheLineLimit(t, repo.events[repo.key(1, "refold")].RawICAL, body)
			})
		}
	}
}

// RFC 6350 §3.2 holds a vCard line to the same 75 octets.
func TestVCardRefoldKeepsEveryLineWithinSeventyFiveOctets(t *testing.T) {
	for name, char := range splitCharacters {
		for _, continuations := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/%d continuations", name, continuations), func(t *testing.T) {
				body := buildVCard("4.0", "UID:refold", "FN:Refold", splitCharacterLine("NOTE", char, continuations))
				h := addressBookServer(0, nil)
				rr := putResource(h, &store.User{ID: 1}, "/dav/addressbooks/5/refold.vcf", body, nil)
				if rr.Code != http.StatusCreated || rr.Header().Get("ETag") != "" {
					t.Fatalf("PUT = %d with ETag %q, want 201 without one", rr.Code, rr.Header().Get("ETag"))
				}
				assertFoldedWithinTheLineLimit(t, storedContact(h, "refold").RawVCard, body)
			})
		}
	}
}

// Folding a lengthened continuation again can add a physical line, a few
// octets. A body that would then exceed max-resource-size keeps the folds
// moved off the character, the longer line included, rather than be stored
// past the limit RFC 4791 §5.3.2.1 and RFC 6352 §6.3.2.1 hold it to.
func TestRefoldAtTheSizeLimitStaysWithinIt(t *testing.T) {
	line := splitCharacterLine("DESCRIPTION", "😀", 1)
	frame := buildCalendarObject(buildVEvent("refold", line, "X-PAD:"))
	body := strings.Replace(frame, "X-PAD:", "X-PAD:"+strings.Repeat("p", int(maxDAVBodyBytes)-len(frame)), 1)
	h, repo := writableCalendarServer()
	mustPutCalendarObject(t, h, "refold.ics", body)
	stored := repo.events[repo.key(1, "refold")].RawICAL
	if int64(len(stored)) > maxDAVBodyBytes || !utf8.ValidString(stored) {
		t.Fatalf("stored %d octets (UTF-8 %v), want at most %d of UTF-8", len(stored), utf8.ValidString(stored), maxDAVBodyBytes)
	}
	if !slices.Equal(ical.UnfoldLines(stored), ical.UnfoldLines(body)) {
		t.Error("stored body unfolds differently")
	}
}
