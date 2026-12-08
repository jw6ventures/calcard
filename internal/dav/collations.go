package dav

import (
	"strings"

	"golang.org/x/text/cases"
)

func supportedCollationSetProp() *supportedCollationSet {
	return &supportedCollationSet{
		SupportedCollation: []string{"i;ascii-casemap", "i;unicode-casemap"},
	}
}

// supportedCalendarCollations are the collations CalDAV text matching applies,
// which RFC 4791 §7.5 requires to be exactly what
// CALDAV:supported-collation-set advertises. Both do substring matching.
var supportedCalendarCollations = []string{"i;ascii-casemap", "i;octet"}

func caldavSupportedCollationSetProp() *caldavSupportedCollationSet {
	return &caldavSupportedCollationSet{SupportedCollation: supportedCalendarCollations}
}

// calendarCollationSupported reports whether a CALDAV:text-match collation
// attribute names a collation the matcher implements. RFC 4791 §7.5 makes the
// attribute optional and defaults it to i;ascii-casemap, so an absent value is
// supported; "default" is the RFC 4790 alias for the server's default.
func calendarCollationSupported(collation string) bool {
	_, ok := calendarCollationFolder(collation)
	return ok
}

// calendarCollationFolder returns the folding one collation identifier applies
// to both the search string and the value it is matched against. RFC 4791 §7.5
// forbids a wildcard in the identifier, so one is refused before lookup rather
// than expanded.
func calendarCollationFolder(collation string) (func(string) string, bool) {
	normalized := asciiCasemapFold(collation)
	if strings.Contains(normalized, "*") {
		return nil, false
	}
	switch normalized {
	case "", asciiCasemapFold("default"), asciiCasemapFold("i;ascii-casemap"):
		return asciiCasemapFold, true
	case asciiCasemapFold("i;octet"):
		// RFC 4790 §9.3 compares octet by octet, so the value passes through.
		return func(s string) string { return s }, true
	default:
		return nil, false
	}
}

// asciiCasemapFold folds a string the RFC 4790 i;ascii-casemap way: US-ASCII
// letters map to their uppercase form and every other octet is left alone.
// strings.ToUpper cannot stand in for it, because case-folding non-ASCII text
// makes values match that the advertised collation says must not.
func asciiCasemapFold(s string) string {
	if !strings.ContainsFunc(s, isASCIILower) {
		return s
	}
	folded := []byte(s)
	for i, b := range folded {
		if b >= 'a' && b <= 'z' {
			folded[i] = b - ('a' - 'A')
		}
	}
	return string(folded)
}

func isASCIILower(r rune) bool {
	return r >= 'a' && r <= 'z'
}

var supportedCardDAVCollations = map[string]struct{}{
	"":                  {},
	"default":           {},
	"i;ascii-casemap":   {},
	"i;unicode-casemap": {},
}

// collationFold applies the appropriate case folding for the given collation.
// For "i;ascii-casemap" it uses ASCII-only uppercasing per RFC 4790.
// For "i;unicode-casemap" (or empty/default) it uses Unicode case folding per RFC 5051.
func collationFold(s, collation string) string {
	switch strings.ToLower(strings.TrimSpace(collation)) {
	case "i;ascii-casemap":
		return asciiCasemapFold(s)
	default:
		return cases.Fold().String(s)
	}
}
