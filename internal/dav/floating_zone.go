package dav

import (
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// floatingZone resolves a floating iCalendar value -- one carrying neither a
// TZID parameter nor a zone suffix -- to an absolute instant, which RFC 4791
// §7.3 makes the request's CALDAV:timezone, else the collection's
// CALDAV:calendar-timezone, else UTC.
//
// The observances the definition ships are what answer, because the definition
// is the reference §7.3 names. A TZID that also happens to name an IANA zone
// does not make the host's copy authoritative: the two can disagree, and
// answering from the host's would resolve the value against a zone the request
// never described.
//
// loc holds the host's location only as the fallback for a definition this
// server cannot walk -- one carrying no usable STANDARD or DAYLIGHT observance.
// The two are never both in force, so whichever is set is the zone. defined
// records that a VTIMEZONE was supplied at all, which §7.3 selects even when
// neither source can resolve through it and its values are read as UTC.
type floatingZone struct {
	defined     bool
	loc         *time.Location
	observances *ical.IndexedTimezoneObservances
}

// newFloatingZone reads the first VTIMEZONE out of an iCalendar object. An
// empty or unusable definition yields the zero value, which resolves as UTC.
func newFloatingZone(icalText string) floatingZone {
	if strings.TrimSpace(icalText) == "" {
		return floatingZone{}
	}
	root, err := parseICalendarObject(icalText)
	if err != nil {
		return floatingZone{}
	}
	for _, child := range root.children {
		if child.name != "VTIMEZONE" {
			continue
		}
		tzid := timezoneID(child)
		if tzid == "" {
			return floatingZone{}
		}
		if observances, ok := submittedTimezoneObservances(root, tzid); ok {
			return floatingZone{defined: true, observances: observances}
		}
		// Nothing walkable was submitted. The host's database is the only
		// remaining source of rules for this name.
		if loc, ok := ical.HostLocation(tzid); ok {
			return floatingZone{defined: true, loc: loc}
		}
		return floatingZone{defined: true}
	}
	return floatingZone{}
}

// reportFloatingZone selects the zone a calendaring REPORT resolves floating
// values against, which RFC 4791 §7.3 orders: the CALDAV:timezone the request
// carries, else the CALDAV:calendar-timezone the targeted collection defines,
// else UTC. requestTimezone is empty for free-busy, which has no such element.
func reportFloatingZone(requestTimezone string, collectionTimezone *string) floatingZone {
	zone := newFloatingZone(requestTimezone)
	if !zone.defined && collectionTimezone != nil {
		zone = newFloatingZone(wrapCalendarTimezone(*collectionTimezone))
	}
	return zone
}

func (z floatingZone) resolve(value string) (time.Time, bool) {
	if z.loc != nil {
		parsed, err := ical.ParseDateTimeInLocation(value, z.loc)
		return parsed, err == nil
	}
	wall, err := ical.ParseDateTime(value)
	if err != nil {
		return time.Time{}, false
	}
	if offset, ok := observanceOffsetAtWall(z.observances, wall); ok {
		return wall.Add(-offset).UTC(), true
	}
	return wall, true
}

// resolveWall is resolve for a floating wall clock already read, held as the
// UTC time with the same fields.
func (z floatingZone) resolveWall(wall time.Time) time.Time {
	if z.loc != nil {
		if z.loc == time.UTC {
			return wall
		}
		return ical.WallClockIn(z.loc, wall).UTC()
	}
	if offset, ok := observanceOffsetAtWall(z.observances, wall); ok {
		return wall.Add(-offset).UTC()
	}
	return wall
}

// readsUTC reports a zone every value is read in UTC through, as one no
// definition was supplied for is.
func (z floatingZone) readsUTC() bool {
	return z.loc == time.UTC || z.loc == nil && z.observances == nil
}

// wallClock renders an instant as the wall-clock reading in the zone, which is
// the spelling a DATE or floating value is written back out with.
func (z floatingZone) wallClock(instant time.Time) time.Time {
	if z.loc != nil {
		return instant.In(z.loc)
	}
	if offset, ok := observanceOffsetAtInstant(z.observances, instant); ok {
		return instant.Add(offset).UTC()
	}
	return instant.UTC()
}
