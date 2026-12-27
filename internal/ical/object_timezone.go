package ical

import "time"

// ObjectTimezone is the zone a TZID names within one calendar object, read as
// the DAV layer's matcher reads it: through the VTIMEZONE the object ships for
// it, unless that is a definition the server wrote for a zone the host
// defines (TimezoneComponent.HostDefinition), and otherwise through the host's zone of that name. It is not safe
// for concurrent use.
type ObjectTimezone struct {
	definition tzidDefinition
}

// ResolveObjectTimezone resolves tzid within the calendar object whose
// unfolded content lines are lines. With no lines it is the host's zone of
// that name.
func ResolveObjectTimezone(lines []string, tzid string) ObjectTimezone {
	return ObjectTimezone{definition: resolveTZID(lines, tzid)}
}

// Defined reports whether the object or the host defines the zone.
func (z ObjectTimezone) Defined() bool {
	return z.definition.observances != nil || z.definition.host != nil
}

// Instant is the instant a wall-clock reading in the zone names, held as the
// UTC time with the same fields as ParseDateTime returns it. A reading a
// transition skips is read with the offset before the gap, and one it repeats
// is its first occurrence (RFC 5545 §3.3.5). A zone neither the object nor the
// host defines reads the wall clock as UTC.
func (z ObjectTimezone) Instant(wall time.Time) time.Time {
	return z.definition.instant(wall)
}

// ZoneOffset is the UTC offset a zone keeps from the instant From on.
type ZoneOffset struct {
	From   time.Time
	Offset time.Duration
}

// Offsets is IndexedTimezoneObservances.Offsets of the object's own definition
// of the zone. ok is false as well when the zone is not read through one.
func (z ObjectTimezone) Offsets(from, through time.Time) (offsets []ZoneOffset, ok bool) {
	return z.definition.observances.Offsets(from, through, z.definition.onsets)
}
