package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
)

// The cost of validating a PUT whose zone spends most of a write's budget, as
// TestPutAcceptsADefinitionOfTwoHundredObservances bounds it.
func BenchmarkPutValidationOfTwoHundredObservances(b *testing.B) {
	raw := manyObservanceObject("two-hundred", 200, 0, "")
	useTimezoneOnsets(b, ical.MaxHeldOnsets)
	for b.Loop() {
		sharedTimezoneOnsets = ical.NewTimezoneOnsets(ical.MaxHeldOnsets)
		if _, fault := validateCalendarObjectForStorage(raw, nil); fault != nil {
			b.Fatalf("refused: %+v", fault)
		}
	}
}

// The cost of refusing a PUT whose zone spends a write's whole budget, as
// TestPutBoundsADefinitionOfAThousandObservances bounds it.
func BenchmarkPutValidationOfAThousandObservances(b *testing.B) {
	raw := manyObservanceObject("thousand", 1000, 0, "")
	useTimezoneOnsets(b, ical.MaxHeldOnsets)
	for b.Loop() {
		sharedTimezoneOnsets = ical.NewTimezoneOnsets(ical.MaxHeldOnsets)
		if _, fault := validateCalendarObjectForStorage(raw, nil); fault == nil || fault.status != http.StatusForbidden {
			b.Fatalf("fault = %+v, want 403", fault)
		}
	}
}

// The cost of a calendar-query whose request pool runs out over resources with
// hostile zones, as TestCalendarQueryOverHostileZonesIsBoundedAsAWhole bounds it.
func BenchmarkCalendarQueryOverHostileZones(b *testing.B) {
	h := hostileRecurrenceServer()
	h.store.Events = &fakeEventRepo{ignoreFilter: true, events: hostileResources(30, "")}
	useTimezoneOnsets(b, ical.MaxHeldOnsets)
	for b.Loop() {
		sharedTimezoneOnsets = ical.NewTimezoneOnsets(ical.MaxHeldOnsets)
		rr, _ := reportOver(b, h, queryHead+`<D:getetag/>`+queryTail)
		if rr.Code != http.StatusMultiStatus {
			b.Fatalf("status %d: %s", rr.Code, rr.Body.String())
		}
	}
}
