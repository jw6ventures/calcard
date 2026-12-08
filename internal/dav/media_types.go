package dav

import (
	"mime"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/vcard"
)

// mediaTypeAdvertised reports whether a request's Content-Type names the media
// type the server advertises for that kind of resource. The header is parsed
// rather than prefix-matched, so "text/calendarjunk" is not read as
// "text/calendar" and "application/ical" is not accepted at all, and a version
// parameter is checked against the advertised versions rather than ignored.
func mediaTypeAdvertised(header, mediaType string, versions []string) bool {
	parsed, params, err := mime.ParseMediaType(header)
	if err != nil {
		return false
	}
	if parsed != mediaType {
		return false
	}
	version, ok := params["version"]
	if !ok {
		return true
	}
	return slices.Contains(versions, strings.TrimSpace(version))
}

// declaresCharset reports whether contentType, a media type
// mediaTypeAdvertised accepted, declares no charset or one of charsets,
// compared without regard to case.
func declaresCharset(contentType string, charsets ...string) bool {
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	charset, declared := params["charset"]
	if !declared {
		return true
	}
	return slices.ContainsFunc(charsets, func(allowed string) bool { return strings.EqualFold(strings.TrimSpace(charset), allowed) })
}

// cardMatchesDeclaredVersion reports whether card, which validateVCard
// accepted, carries the VERSION a version parameter on contentType names, as
// RFC 6350 §10.1 requires of every card in a text/vcard body, or contentType
// names none.
func cardMatchesDeclaredVersion(contentType, card string) bool {
	if contentType == "" {
		return true
	}
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	version, declared := params["version"]
	if !declared {
		return true
	}
	versions := vcard.ReadStructure(card).Versions
	return len(versions) == 1 && versions[0] == strings.TrimSpace(version)
}
