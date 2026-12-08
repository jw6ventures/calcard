package dav

import (
	"regexp"
	"strings"
)

// Properties whose value is a date or timestamp, which vCard 3.0 writes in ISO
// 8601 extended form and vCard 4.0 in basic form.
var vcardDateProperties = map[string]struct{}{
	"ANNIVERSARY":   {},
	"BDAY":          {},
	"REV":           {},
	"X-ANNIVERSARY": {},
}

var (
	extendedDateRe     = regexp.MustCompile(`^(\d{4})-(\d{2})-(\d{2})$`)
	extendedMonthDayRe = regexp.MustCompile(`^--(\d{2})-(\d{2})$`)
	basicDateRe        = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})$`)
	basicMonthDayRe    = regexp.MustCompile(`^--(\d{2})(\d{2})$`)
	// vCard 4.0 times have no fractions of a second (RFC 6350 Section 4.3.3),
	// so the extended form's fraction is not carried across.
	extendedTimeRe = regexp.MustCompile(`^(\d{2})(?::(\d{2})(?::(\d{2})(?:[.,]\d+)?)?)?(Z|[+-]\d{2}(?::?\d{2})?)?$`)
	basicTimeRe    = regexp.MustCompile(`^(\d{2})(?:(\d{2})(\d{2})?)?(Z|[+-]\d{2}(?:\d{2})?)?$`)
	extendedOffset = regexp.MustCompile(`^([+-])(\d{2}):?(\d{2})?$`)
	basicOffset    = regexp.MustCompile(`^([+-])(\d{2})(\d{2})?$`)
)

// appleStandInYear is the year Apple writes in place of a missing one.
const appleStandInYear = "1604"

// standInYear gives a year-less date the form RFC 2426 can express, which has
// no truncated date: the stand-in year Apple's clients write, named in
// X-APPLE-OMIT-YEAR so that they and this server read it as no year.
func standInYear(line *vcardLine) {
	rest, ok := strings.CutPrefix(line.value, "--")
	if !ok || len(line.paramValues("X-APPLE-OMIT-YEAR")) > 0 {
		return
	}
	if len(rest) < 5 || rest[2] != '-' {
		return
	}
	line.value = appleStandInYear + "-" + rest
	line.setParamValues("X-APPLE-OMIT-YEAR", []string{appleStandInYear})
}

// upgradeGeoValue turns the vCard 3.0 "latitude;longitude" pair into the geo:
// URI of vCard 4.0 (RFC 6350 Section 6.5.2).
func upgradeGeoValue(value string) string {
	if hasGeoScheme(value) {
		return value
	}
	return "geo:" + strings.Replace(value, ";", ",", 1)
}

// downgradeGeoValue reads the latitude and longitude of a geo: URI. Altitude
// and the URI's own parameters have no place in a vCard 3.0 pair, and RFC 6350
// erratum 3846 escapes the comma like any comma in a text value.
func downgradeGeoValue(value string) string {
	position := strings.TrimSpace(value)
	if hasGeoScheme(position) {
		position = position[len("geo:"):]
	}
	position, _, _ = strings.Cut(position, ";")
	coordinates := strings.Split(strings.ReplaceAll(position, `\,`, ","), ",")
	if len(coordinates) < 2 {
		return value
	}
	return strings.TrimSpace(coordinates[0]) + ";" + strings.TrimSpace(coordinates[1])
}

func hasGeoScheme(value string) bool {
	value = strings.TrimSpace(value)
	return len(value) >= len("geo:") && strings.EqualFold(value[:len("geo:")], "geo:")
}

// upgradeTimeZone gives a vCard 3.0 offset the type vCard 4.0 needs to read it
// as one: RFC 2426 Section 3.4.1 defaults TZ to a UTC offset, RFC 6350 Section
// 6.5.1 to text, and writes the offset without a colon.
func upgradeTimeZone(line *vcardLine) {
	switch {
	case line.hasParamValue("VALUE", "utc-offset"):
		if offset, ok := basicUTCOffset(line.value); ok {
			line.value = offset
		}
	case len(line.paramValues("VALUE")) > 0:
	default:
		if offset, ok := basicUTCOffset(line.value); ok {
			line.value = offset
			line.setParamValues("VALUE", []string{"utc-offset"})
		}
	}
}

// downgradeTimeZone is the reverse of upgradeTimeZone.
func downgradeTimeZone(line *vcardLine) {
	switch {
	case line.hasParamValue("VALUE", "utc-offset"):
		if match := basicOffset.FindStringSubmatch(strings.TrimSpace(line.value)); match != nil {
			line.value = match[1] + match[2] + ":" + minutesOrZero(match[3])
		}
		line.removeParams("VALUE")
	case len(line.paramValues("VALUE")) == 0:
		line.setParamValues("VALUE", []string{"text"})
	}
}

func basicUTCOffset(value string) (string, bool) {
	match := extendedOffset.FindStringSubmatch(strings.TrimSpace(value))
	if match == nil {
		return "", false
	}
	return match[1] + match[2] + match[3], true
}

func minutesOrZero(minutes string) string {
	if minutes == "" {
		return "00"
	}
	return minutes
}

// upgradeDateValue maps a vCard 3.0 date or timestamp to the basic ISO 8601
// form of vCard 4.0.
func upgradeDateValue(line *vcardLine, name string) {
	line.value = compactVCardDateTime(line.value)
	if name == "REV" && line.value != "" && !strings.Contains(line.value, "T") {
		// RFC 6350 Section 6.7.4: REV is a timestamp, which a date is not.
		line.value += "T000000Z"
	}
	// Apple has no year-less date, so it writes a stand-in year and names it;
	// a 4.0 reader would show that year as the birth year.
	standIn := line.paramValues("X-APPLE-OMIT-YEAR")
	if len(standIn) == 0 || len(line.value) < 8 || !basicDateRe.MatchString(line.value[:8]) {
		return
	}
	if line.value[:4] == strings.TrimSpace(standIn[0]) {
		line.value = "--" + line.value[4:]
		line.removeParams("X-APPLE-OMIT-YEAR")
	}
}

// compactVCardDateTime rewrites an ISO 8601 extended date, time or timestamp in
// the basic form. A value in any other shape is returned as it was, so a
// conversion never leaves the two halves of a timestamp in different forms.
func compactVCardDateTime(value string) string {
	date, timeOfDay, hasTime := strings.Cut(value, "T")
	if match := extendedDateRe.FindStringSubmatch(date); match != nil {
		date = match[1] + match[2] + match[3]
	} else if match := extendedMonthDayRe.FindStringSubmatch(date); match != nil {
		date = "--" + match[1] + match[2]
	} else if hasTime && date != "" {
		return value
	}
	if !hasTime {
		return date
	}
	match := extendedTimeRe.FindStringSubmatch(timeOfDay)
	if match == nil {
		return value
	}
	zone := strings.Replace(match[4], ":", "", 1)
	return date + "T" + match[1] + match[2] + match[3] + zone
}

// expandVCardDateTime rewrites an ISO 8601 basic date, time or timestamp in the
// extended form, with the same all-or-nothing rule as compactVCardDateTime.
func expandVCardDateTime(value string) string {
	date, timeOfDay, hasTime := strings.Cut(value, "T")
	if match := basicDateRe.FindStringSubmatch(date); match != nil {
		date = match[1] + "-" + match[2] + "-" + match[3]
	} else if match := basicMonthDayRe.FindStringSubmatch(date); match != nil {
		date = "--" + match[1] + "-" + match[2]
	} else if hasTime && date != "" {
		return value
	}
	if !hasTime {
		return date
	}
	match := basicTimeRe.FindStringSubmatch(timeOfDay)
	if match == nil {
		return value
	}
	extended := match[1]
	if match[2] != "" {
		extended += ":" + match[2]
		if match[3] != "" {
			extended += ":" + match[3]
		}
	}
	zone := match[4]
	if len(zone) == 5 {
		zone = zone[:3] + ":" + zone[3:]
	}
	return date + "T" + extended + zone
}
