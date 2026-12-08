package dav

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
)

func extractVCardVersion(raw string) string {
	version, count := "", 0
	for _, line := range ical.UnfoldLines(raw) {
		line = strings.TrimSpace(line)
		if !ical.HasPrefixFold(line, "VERSION:") {
			continue
		}
		count++
		version = strings.TrimSpace(line[len("VERSION:"):])
	}
	if count != 1 {
		return ""
	}
	return version
}

// addressDataForQuery returns the vCard data a CARDDAV:address-data request
// should receive, converting the stored copy when the client asked for the
// other advertised version. The conversion runs under ctx, so a request whose
// client went away or whose deadline passed stops converting and reports the
// context's error. It reports false, with no error, for the
// CARDDAV:supported-address-data-conversion precondition (RFC 6352 §8.7).
func addressDataForQuery(ctx context.Context, raw string, query *addressDataQuery) (string, bool, error) {
	if query == nil {
		return raw, true, nil
	}
	version := strings.TrimSpace(query.Version)
	if version == "" {
		return raw, true, nil
	}
	converted, err := convertVCardVersionContext(ctx, raw, version)
	switch {
	case err == nil:
		return converted, true, nil
	case errors.Is(err, errVCardConversionRefused):
		return "", false, nil
	default:
		return "", false, err
	}
}

// vcardDataForAccept negotiates the vCard version named by an Accept header,
// converting the stored copy when the client asked for the other advertised
// version. It reports whether the data it returns is a conversion rather than
// the stored octets, and errVCardConversionRefused when nothing the client
// accepts can be produced; it stops with ctx's error once ctx ends.
//
// A range that accepts text/vcard without naming a version, or names the
// stored one, is answered with the stored copy wherever it sits in the header;
// otherwise the first range naming a version the stored one converts to is.
//
// The Accept header is the client's to make as long as the server will read
// it, and a card can be megabytes, so the work is O(card) + O(header) however
// many ranges it holds: the stored VERSION is read once, a version the card
// has no conversion to is refused by name alone, and since 3.0 and 4.0 are the
// only pair that convert, at most one conversion is ever attempted.
func vcardDataForAccept(ctx context.Context, rawVCard, acceptHeader string) (string, bool, error) {
	acceptHeader = strings.TrimSpace(acceptHeader)
	if acceptHeader == "" {
		return rawVCard, false, nil
	}

	storedRead := false
	stored, convertible := "", false
	target := ""
	for rawRange := range strings.SplitSeq(acceptHeader, ",") {
		version, accepted := acceptedVCardVersion(rawRange)
		if !accepted {
			continue
		}
		if version == "" {
			return rawVCard, false, nil
		}
		if !storedRead {
			stored, convertible = acceptStoredVCardVersion(rawVCard)
			storedRead = true
		}
		if version == stored {
			return rawVCard, false, nil
		}
		if target == "" && convertible && vcardConversionPossible(stored, version) {
			target = version
		}
	}
	if target == "" {
		return "", false, errVCardConversionRefused
	}
	converted, err := convertVCardVersionFrom(ctx, rawVCard, stored, target)
	if err != nil {
		return "", false, err
	}
	return converted, true, nil
}

// acceptedVCardVersion reads one Accept range: whether it accepts text/vcard
// at a nonzero quality, and the vCard version it names, "" for none.
func acceptedVCardVersion(rawRange string) (string, bool) {
	parts := strings.Split(rawRange, ";")
	switch strings.ToLower(strings.TrimSpace(parts[0])) {
	case "*/*", "text/*", "text/vcard":
	default:
		return "", false
	}

	quality := 1.0
	version := ""
	for _, part := range parts[1:] {
		param := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(param) != 2 {
			continue
		}
		name := strings.TrimSpace(param[0])
		value := strings.TrimSpace(strings.Trim(strings.TrimSpace(param[1]), `"`))
		if strings.EqualFold(name, "q") {
			if parsed, err := strconv.ParseFloat(value, 64); err == nil {
				quality = parsed
			}
			continue
		}
		if strings.EqualFold(name, "version") && version == "" {
			version = value
		}
	}
	if quality <= 0 {
		return "", false
	}
	return version, true
}

// acceptStoredVCardVersion is the VERSION a stored card declares, and whether
// the card can be converted at all. A card whose VERSION the converter cannot
// read is never converted, but one that still declares a plain VERSION line is
// served to a client asking for that version.
func acceptStoredVCardVersion(rawVCard string) (string, bool) {
	if version, err := storedVCardVersion(rawVCard); err == nil {
		return version, true
	}
	return extractVCardVersion(rawVCard), false
}
