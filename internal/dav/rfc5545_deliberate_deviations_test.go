package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// Deliberate deviations from RFC 5545 MUSTs that bind the producer: each
// object below breaks one, and each is stored as sent with a strong ETag,
// since refusing it would lose the event over something no reader here
// depends on.
func TestProducerErrorsAreStoredAsSent(t *testing.T) {
	tests := []struct{ name, why, component string }{
		{"DISPLAY alarm without DESCRIPTION", "§3.6.6; the server fires no alarms",
			buildVEvent("dev", buildComponent("VALARM", "ACTION:DISPLAY", "TRIGGER:-PT5M"))},
		{"repeated single-occurrence properties", "§3.8; the reading client chooses",
			buildVEvent("dev", "SUMMARY:a", "SUMMARY:b", "DESCRIPTION:a", "DESCRIPTION:b", "LOCATION:a", "LOCATION:b", "DTSTAMP:"+testDTStamp)},
		{"zero-length event", "§3.8.2.2 erratum 6109; §3.6.1 reads it as an instant",
			buildVEvent("dev", "DTSTART:20260105T090000Z", "DTEND:20260105T090000Z")},
		{"DATE without VALUE=DATE", "§3.3.4; eight digits are unambiguous",
			buildVEvent("dev", "DTSTART:20260105")},
		{"DATE start with an hour DURATION", "§3.8.2.5; read as whole days",
			buildVEvent("dev", "DTSTART;VALUE=DATE:20260105", "DURATION:PT24H")},
		{"bare RSVP parameter", "§3.2.17; read as absent",
			buildVEvent("dev", "ATTENDEE;RSVP:mailto:a@example.test")},
		{"C0 control characters", "§3.3.11; XML output is sanitised",
			buildVEvent("dev", "SUMMARY:a\x01b\x1fc")},
		{"CAL-ADDRESS, URI and SENT-BY unchecked", "§3.3.3, §3.3.13, erratum 2516; nothing is dereferenced",
			buildVEvent("dev", "ATTENDEE:jane@example.com", "URL:not a uri", "ORGANIZER;SENT-BY=mailto:a@example.test:mailto:b@example.test")},
		{"EXRULE kept", "Appendix A.3 removed it; stored and not applied",
			buildVEvent("dev", "RRULE:FREQ=DAILY;COUNT=7", "EXRULE:FREQ=WEEKLY;BYDAY=MO")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := buildCalendarObject(tt.component)
			h, repo := writableCalendarServer()
			rr := putCalendarObject(t, h, "dev.ics", body)
			if rr.Code != http.StatusCreated {
				t.Fatalf("%s: PUT = %d, want 201; body: %s", tt.why, rr.Code, rr.Body.String())
			}
			assertStoredVerbatim(t, rr, repo, "dev", body)
		})
	}
}

// Deliberate deviation from RFC 5545 Appendix A.3, which removed EXRULE:
// stored, the rule is not applied, so the instances it would exclude are
// still reported. No mainstream client writes EXRULE.
func TestExRuleIsNotApplied(t *testing.T) {
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "exrule.ics", buildCalendarObject(buildVEvent("exrule",
		"DTSTART:20260104T090000Z", "DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=7", "EXRULE:FREQ=WEEKLY;BYDAY=MO")))
	want := []string{"/dav/calendars/1/exrule.ics"}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260105T083000Z", "20260105T093000Z")); !slices.Equal(got, want) {
		t.Errorf("Monday instance matched %v, want %v", got, want)
	}
}

// Deliberate deviations the server completes rather than refuses, storing an
// object that complies and withholding the ETag (RFC 4791 §5.3.4): a missing
// VERSION, PRODID or DTSTAMP is added (RFC 5545 §3.6, §3.8.7.2), and a one-day
// DATE event whose DTEND equals its DTSTART ends the day after (§3.8.2.2).
func TestProducerOmissionsAreCompleted(t *testing.T) {
	tests := []struct{ name, raw, want string }{
		{"VERSION, PRODID and DTSTAMP added",
			"BEGIN:VCALENDAR\r\n" + buildComponent("VEVENT", "UID:dev", "DTSTART:"+testDTStart, "LAST-MODIFIED:20240101T000000Z") + "END:VCALENDAR\r\n",
			"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:" + calDAVServerProdID + "\r\n" +
				buildComponent("VEVENT", "UID:dev", "DTSTAMP:20240101T000000Z", "DTSTART:"+testDTStart, "LAST-MODIFIED:20240101T000000Z") + "END:VCALENDAR\r\n"},
		{"one-day DATE DTEND moved to the next day",
			buildCalendarObject(buildVEvent("dev", "DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260105")),
			buildCalendarObject(buildVEvent("dev", "DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, repo := writableCalendarServer()
			rr := mustPutCalendarObject(t, h, "dev.ics", tt.raw)
			if rr.Header().Get("ETag") != "" {
				t.Error("PUT returned an ETag for an object it completed")
			}
			if stored := repo.events[repo.key(1, "dev")]; stored == nil || stored.RawICAL != tt.want {
				t.Fatalf("stored %+v, want %q", stored, tt.want)
			}
		})
	}
}

// Deliberate strictness under RFC 5545 §3.8.5.3, which only says SHOULD NOT:
// the recurrence set of two RRULEs is undefined, so no two clients agree on
// what such an object means, and it is refused.
func TestSecondRRuleIsRefused(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"two RRULEs": buildCalendarObject(buildVEvent("dev", "RRULE:FREQ=DAILY;COUNT=2", "RRULE:FREQ=WEEKLY;COUNT=2")),
	})
}

// Deliberate leniency under RFC 4791 §5.3.2.1: text/calendar parameters other
// than version and charset are not held against the body. A METHOD parameter
// on a body without METHOD, or a component parameter naming another type,
// leaves an object that complies with §4.1 whatever the label says; refusing
// would only lose data.
func TestOtherCalendarMediaTypeParametersAreIgnored(t *testing.T) {
	for _, contentType := range []string{"text/calendar; method=REQUEST", "text/calendar; component=VTODO"} {
		h, _ := writableCalendarServer()
		rr := serveDirect(h.Put, &store.User{ID: 1}, newDAVRequest(http.MethodPut, "/dav/calendars/1/labelled.ics",
			strings.NewReader(buildCalendarObject(buildVEvent("labelled"))), map[string]string{"Content-Type": contentType}))
		if rr.Code != http.StatusCreated {
			t.Errorf("PUT as %q = %d, want 201; body: %s", contentType, rr.Code, rr.Body.String())
		}
	}
}

// RFC 6352 leaves the status of its preconditions open, and the CardDAV PUT
// answers each with the 4xx that names its fault, carrying the DAV:error
// clients read: 400 for data invalid for its type, 415 for a type the server
// does not support, and 413 for a body over CARDDAV:max-resource-size, where
// CalDAV answers 403 (RFC 4791 §1.3: resubmitting cannot succeed).
func TestPutPreconditionStatuses(t *testing.T) {
	big := strings.Repeat("x", int(maxDAVBodyBytes)+1)
	tests := []struct {
		name, target, contentType, body, precondition string
		status                                        int
	}{
		{"invalid vCard", "/dav/addressbooks/5/a.vcf", "text/vcard", "BEGIN:VCARD\r\nEND:VCARD\r\n", "valid-address-data", http.StatusBadRequest},
		{"unsupported card type", "/dav/addressbooks/5/a.vcf", "text/x-vcard", buildVCard("3.0", "UID:a", "FN:A"), "supported-address-data", http.StatusUnsupportedMediaType},
		{"card over the size limit", "/dav/addressbooks/5/a.vcf", "text/vcard", big, "max-resource-size", http.StatusRequestEntityTooLarge},
		{"calendar object over the size limit", "/dav/calendars/1/a.ics", "text/calendar", big, "max-resource-size", http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, _ := writableCalendarServer()
			h.store.Contacts = &fakeContactRepo{contacts: map[string]*store.Contact{}}
			h.store.AddressBooks = addressBookServer(0, nil).store.AddressBooks
			rr := serveDirect(h.Put, &store.User{ID: 1}, newDAVRequest(http.MethodPut, tt.target,
				strings.NewReader(tt.body), map[string]string{"Content-Type": tt.contentType}))
			assertCardDAVPreconditionStatus(t, rr, tt.status, tt.precondition)
		})
	}
}
