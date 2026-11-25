package dav

import (
	"net/http"
	"testing"
)

// RFC 5545 §3.4 has applications ignore an iana-comp they do not recognise,
// RFC 9073 §4 adds PARTICIPANT, VLOCATION and VRESOURCE inside the scheduling
// components, RFC 10051 §8 adds VSTATUS inside VTODO, and RFC 9074 §8 puts a
// VLOCATION inside a proximity VALARM. RFC 4791 §5.3.3 has the server store
// them as sent.
func TestIANASubcomponentsAreStoredVerbatim(t *testing.T) {
	location := buildComponent("VLOCATION", "UID:loc1", "NAME:Room 1", "LOCATION-TYPE:office")
	participant := buildComponent("PARTICIPANT", "UID:p1", "PARTICIPANT-TYPE:SPEAKER",
		"CALENDAR-ADDRESS:mailto:s@example.test", location)
	tests := map[string]string{
		"VEVENT with VLOCATION and PARTICIPANT": buildVEvent("rfc9073-event", location, participant,
			buildComponent("VRESOURCE", "UID:r1", "NAME:Projector")),
		"VTODO with VSTATUS": buildVTodo("rfc10051-todo", "STATUS:IN-PROCESS",
			buildComponent("VSTATUS", "UID:s1", "DTSTAMP:"+testDTStamp, "STATUS:IN-PROCESS")),
		"VJOURNAL with PARTICIPANT":  buildVJournal("rfc9073-journal", participant),
		"VFREEBUSY with PARTICIPANT": buildVFreeBusy("rfc9073-freebusy", participant),
		"proximity VALARM with VLOCATION": buildVEvent("rfc9074-alarm", buildComponent("VALARM",
			"ACTION:DISPLAY", "DESCRIPTION:Arrived", "TRIGGER;VALUE=DATE-TIME:19760401T005545Z", "PROXIMITY:ARRIVE",
			buildComponent("VLOCATION", "UID:l", "URL:geo:40.7,-74.0"))),
	}
	for name, component := range tests {
		t.Run(name, func(t *testing.T) {
			h, repo := writableCalendarServer()
			body := buildCalendarObject(component)
			rr := mustPutCalendarObject(t, h, "extension.ics", body)
			assertStoredVerbatim(t, rr, repo, uidOf(t, component), body)
		})
	}
}

// The standard components keep the places RFC 5545 gives them, so one nested
// where RFC 5545 puts none is still refused.
func TestStandardComponentsOutOfPlaceAreRefused(t *testing.T) {
	tests := map[string]string{
		"VEVENT inside VEVENT":    buildVEvent("nested-event", buildVEvent("inner")),
		"VTIMEZONE inside VEVENT": buildVEvent("nested-zone", buildVTimezone("Inner/Zone")),
		"VALARM inside VJOURNAL": buildVJournal("journal-alarm", buildComponent("VALARM",
			"ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:-PT5M")),
		"STANDARD inside VEVENT": buildVEvent("nested-observance", buildComponent("STANDARD",
			"DTSTART:19700101T000000", "TZOFFSETFROM:+0000", "TZOFFSETTO:+0000")),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			h, repo := writableCalendarServer()
			rr := putCalendarObject(t, h, "misplaced.ics", buildCalendarObject(body))
			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
			if len(repo.events) != 0 {
				t.Fatalf("refused object was stored: %v", repo.events)
			}
		})
	}
}

// RFC 5545 §3.4 and §3.6 admit an x-comp beside the calendar components and
// have applications ignore one they do not recognise. RFC 4791 §4.1's one
// component type and one UID concern calendar components, so an X- component
// beside a VEVENT is stored as sent and needs no UID of its own.
func TestTopLevelXComponentBesideAnEventIsStoredVerbatim(t *testing.T) {
	body := buildCalendarObject(buildVEvent("with-meta"), buildComponent("X-ACME-META", "X-K:v"))
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "with-meta.ics", body)
	assertStoredVerbatim(t, rr, repo, "with-meta", body)
}

// An object whose only component is an X- one carries no calendar component a
// default collection supports (RFC 4791 §5.3.2.1).
func TestObjectOfOnlyAnXComponentIsUnsupported(t *testing.T) {
	h, repo := writableCalendarServer()
	rr := putCalendarObject(t, h, "thing.ics", buildCalendarObject(buildComponent("X-CALCARD-THING", "UID:thing", "X-K:v")))
	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-component"))
	if len(repo.events) != 0 {
		t.Fatal("refused object was stored")
	}
}
