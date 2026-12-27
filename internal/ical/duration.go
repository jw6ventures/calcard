package ical

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Duration is an RFC 5545 §3.3.6 DURATION. Its weeks and days are nominal: they
// count calendar days on the clock of the zone they are added in, each as long
// as that zone has it last. Its hours, minutes and seconds are elapsed time.
// Neither carries into the other, so PT24H is never a day. Both parts have the
// one sign the value is written with.
type Duration struct {
	// Days is the nominal part, a week counting as seven days.
	Days int
	// Time is the exact part.
	Time time.Duration
}

// ExactDuration is the Duration of a length of elapsed time.
func ExactDuration(length time.Duration) Duration {
	return Duration{Time: length}
}

// Sign is -1, 0 or 1 as d is negative, zero or positive.
func (d Duration) Sign() int {
	switch {
	case d.Days < 0 || d.Time < 0:
		return -1
	case d.Days > 0 || d.Time > 0:
		return 1
	default:
		return 0
	}
}

// After is the instant d after start, which is read on clock, nil standing for
// UTCClock: start's time of day d's days later, resolved as a written local
// time is (RFC 5545 §3.3.5), then d's exact part after that. A negative d
// moves back in the same order. A start on a local time its zone skips is read
// as the instant that time names, whose time of day is the one past the gap.
func (d Duration) After(start time.Time, clock LocalClock) time.Time {
	if d.Days == 0 || clock == nil || clock == UTCClock {
		return start.Add(d.At24Hours())
	}
	return clock.Instant(clock.WallClock(start).AddDate(0, 0, d.Days)).Add(d.Time)
}

const nominalDay = 24 * time.Hour

// At24Hours is how long d lasts where every day has 24 hours. It places no end
// in a zone: After does.
func (d Duration) At24Hours() time.Duration {
	return time.Duration(d.Days)*nominalDay + d.Time
}

// maxOffsetChange is more than any two UTC offsets differ by, each being less
// than a day either side of UTC (ParseUTCOffset).
const maxOffsetChange = 48 * time.Hour

// Longest bounds how far After can move an instant on any clock, in either
// direction, for widening a scan.
func (d Duration) Longest() time.Duration {
	longest := d.At24Hours().Abs()
	switch {
	case d.Days == 0:
		return longest
	case longest > math.MaxInt64-maxOffsetChange:
		return math.MaxInt64
	default:
		return longest + maxOffsetChange
	}
}

// LongestOn is Longest for an instant read on clock.
func (d Duration) LongestOn(clock LocalClock) time.Duration {
	if clock == nil || clock == UTCClock {
		return d.At24Hours().Abs()
	}
	return d.Longest()
}

// LocalClock reads instants as the wall clocks of one zone and back, each wall
// clock held as the UTC time with the same fields. Instant resolves one the
// zone skips at the offset before the gap, and one it repeats as its first
// occurrence (RFC 5545 §3.3.5).
type LocalClock interface {
	WallClock(instant time.Time) time.Time
	Instant(wall time.Time) time.Time
}

type utcClock struct{}

func (utcClock) WallClock(instant time.Time) time.Time { return instant.UTC() }
func (utcClock) Instant(wall time.Time) time.Time      { return wall }

// UTCClock is the clock of UTC.
var UTCClock LocalClock = utcClock{}

// hostClock is the clock of a zone the host defines.
type hostClock struct{ loc *time.Location }

func (c hostClock) WallClock(instant time.Time) time.Time { return WallFields(instant.In(c.loc)) }
func (c hostClock) Instant(wall time.Time) time.Time      { return WallClockIn(c.loc, wall).UTC() }

// WallFields is the UTC time with the fields t shows in its own location.
func WallFields(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

// DurationDays is the number of days a DURATION beside a DATE DTSTART lasts:
// its nominal days and the whole days its exact part reaches into, so an event
// written to last into a day occupies that day, and none for a zero or
// negative one.
func DurationDays(duration Duration) int {
	if duration.Sign() <= 0 {
		return 0
	}
	return duration.Days + int((duration.Time+nominalDay-1)/nominalDay)
}

// NominalDays is the number of days in the length of an occurrence of a DATE
// series: its nominal days, and an exact part measured between two dates, which
// the days between them can leave hours off a multiple of 24, to the nearest.
func NominalDays(length Duration) int {
	if length.Sign() <= 0 {
		return 0
	}
	return length.Days + int((length.Time+nominalDay/2)/nominalDay)
}

// ValidDuration reports whether value is an RFC 5545 §3.3.6 DURATION: P
// followed by days with an optional time, by a time alone, or by weeks alone,
// where a time is T followed by hours, minutes and seconds in that order, each
// at most once. Hours followed directly by seconds, which the grammar reaches
// only through minutes, is accepted too: generators write it and it says one
// thing. A value whose length time.Duration cannot hold is not. It is the
// check a submitted object is held to; ParseDuration reads stored values as
// they were always read.
func ValidDuration(value string) bool {
	_, ok := parseStrictDuration(value)
	return ok
}

// FormatDuration spells duration as an RFC 5545 §3.3.6 DURATION that
// ValidDuration accepts and ParseDuration reads back as duration: whole weeks
// of nominal days alone as weeks, anything else as its days followed by a time
// of hours, minutes and seconds, written from the first non-zero unit to the
// last. A fraction of a second, which no DURATION can state, is dropped.
func FormatDuration(duration Duration) string {
	var b strings.Builder
	days, exact := duration.Days, duration.Time
	if duration.Sign() < 0 {
		b.WriteByte('-')
		days, exact = -days, -exact
	}
	exact = exact.Truncate(time.Second)
	b.WriteByte('P')
	if exact == 0 && days > 0 {
		if days%7 == 0 {
			fmt.Fprintf(&b, "%dW", days/7)
		} else {
			fmt.Fprintf(&b, "%dD", days)
		}
		return b.String()
	}
	if days > 0 {
		fmt.Fprintf(&b, "%dD", days)
	}
	b.WriteByte('T')
	if exact == 0 {
		b.WriteString("0S")
		return b.String()
	}
	parts := []struct {
		count int64
		unit  byte
	}{{int64(exact / time.Hour), 'H'}, {int64(exact % time.Hour / time.Minute), 'M'}, {int64(exact % time.Minute / time.Second), 'S'}}
	first, last := 0, len(parts)-1
	for parts[first].count == 0 {
		first++
	}
	for parts[last].count == 0 {
		last--
	}
	for _, part := range parts[first : last+1] {
		fmt.Fprintf(&b, "%d%c", part.count, part.unit)
	}
	return b.String()
}

func parseStrictDuration(value string) (Duration, bool) {
	value, negative := cutDurationSign(value)
	rest, ok := strings.CutPrefix(value, "P")
	if !ok || rest == "" {
		return Duration{}, false
	}
	datePart, timePart, hasTime := strings.Cut(rest, "T")
	var total Duration
	if datePart != "" {
		n, unit, remainder, ok := durationComponent(datePart)
		if !ok || remainder != "" || unit != 'D' && (unit != 'W' || hasTime) {
			return Duration{}, false
		}
		if total, ok = total.plusUnits(n, unit); !ok {
			return Duration{}, false
		}
	}
	if hasTime {
		if total, ok = addDurationTime(total, timePart); !ok {
			return Duration{}, false
		}
	}
	return total.signed(negative), true
}

// ParseDuration reads a DURATION value as every reader of stored data reads
// it. It is more lenient than RFC 5545 §3.3.6 -- units are read in any order
// and on either side of the T -- because objects were stored under that
// reading, and the reports, free-busy and the indexed columns must go on
// placing them where they always have. A submitted value is held to
// ValidDuration as well. A value whose length time.Duration cannot hold is not
// read.
func ParseDuration(value string) (Duration, bool) {
	value, negative := cutDurationSign(value)
	rest, ok := strings.CutPrefix(value, "P")
	if !ok || rest == "" {
		return Duration{}, false
	}
	var total Duration
	inTime := false
	for rest != "" {
		if rest[0] == 'T' {
			if inTime {
				return Duration{}, false
			}
			inTime, rest = true, rest[1:]
			continue
		}
		n, unit, remainder, ok := durationComponent(rest)
		if !ok || unit == 'M' && !inTime {
			return Duration{}, false
		}
		if total, ok = total.plusUnits(n, unit); !ok {
			return Duration{}, false
		}
		rest = remainder
	}
	return total.signed(negative), true
}

// cutDurationSign is value, upper-cased, without its sign, and whether that
// sign is a minus.
func cutDurationSign(value string) (rest string, negative bool) {
	value = strings.ToUpper(strings.TrimSpace(value))
	if rest, negative = strings.CutPrefix(value, "-"); negative {
		return rest, true
	}
	return strings.TrimPrefix(value, "+"), false
}

func (d Duration) signed(negative bool) Duration {
	if negative {
		return Duration{Days: -d.Days, Time: -d.Time}
	}
	return d
}

// plusUnits is d, which is not negative, with n more of unit: weeks and days
// in its nominal part, hours, minutes and seconds in its exact one. ok is false
// for any other unit, and for a length time.Duration cannot hold.
func (d Duration) plusUnits(n int64, unit byte) (sum Duration, ok bool) {
	days, length := 0, nominalDay
	switch unit {
	case 'W':
		days, length = 7, 7*nominalDay
	case 'D':
		days = 1
	case 'H':
		length = time.Hour
	case 'M':
		length = time.Minute
	case 'S':
		length = time.Second
	default:
		return Duration{}, false
	}
	if n > int64((math.MaxInt64-d.At24Hours())/length) {
		return Duration{}, false
	}
	if days > 0 {
		d.Days += days * int(n)
	} else {
		d.Time += time.Duration(n) * length
	}
	return d, true
}

// durationTimeUnits are the units of an RFC 5545 §3.3.6 dur-time, in the
// order they are written.
const durationTimeUnits = "HMS"

// addDurationTime adds to total the dur-time timePart, the text after a
// duration's T, which holds at least one of hours, minutes and seconds, in
// that order.
func addDurationTime(total Duration, timePart string) (Duration, bool) {
	if timePart == "" {
		return Duration{}, false
	}
	units := durationTimeUnits
	for timePart != "" {
		n, unit, remainder, ok := durationComponent(timePart)
		if !ok {
			return Duration{}, false
		}
		at := strings.IndexByte(units, unit)
		if at < 0 {
			return Duration{}, false
		}
		if total, ok = total.plusUnits(n, unit); !ok {
			return Duration{}, false
		}
		units, timePart = units[at+1:], remainder
	}
	return total, true
}

// durationComponent splits the digits and the unit letter that start value
// from what follows them.
func durationComponent(value string) (n int64, unit byte, remainder string, ok bool) {
	digits := 0
	for digits < len(value) && value[digits] >= '0' && value[digits] <= '9' {
		digits++
	}
	if digits == 0 || digits == len(value) {
		return 0, 0, "", false
	}
	n, err := strconv.ParseInt(value[:digits], 10, 64)
	if err != nil {
		return 0, 0, "", false
	}
	return n, value[digits], value[digits+1:], true
}
