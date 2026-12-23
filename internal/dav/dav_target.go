package dav

import (
	"context"
	"net/http"
	"net/url"
	"path"
	"strings"
)

type davPathDomain uint8

const (
	davPathUnknown davPathDomain = iota
	davPathCalendar
	davPathAddressBook
)

type davTarget struct {
	CleanPath         string
	Domain            davPathDomain
	CollectionSegment string
	// MemberSegment is the decoded last segment naming the member, and
	// ResourceName the stored name it resolves to.
	MemberSegment string
	ResourceName  string
	Resource      bool
	Valid         bool
}

// isCalendarCollection reports whether t names a calendar collection.
func (t davTarget) isCalendarCollection() bool {
	return t.Valid && t.Domain == davPathCalendar && !t.Resource && t.CollectionSegment != ""
}

// parseDAVTarget and parsedDAVTarget take a decoded path, such as
// r.URL.Path; a DAV:href from a body goes through normalizeDAVHref first.
func parseDAVTarget(rawPath string) davTarget {
	cleanPath := cleanDAVPath(rawPath)
	domain, rest, ok := splitDAVDomain(cleanPath)
	if !ok {
		return davTarget{CleanPath: cleanPath}
	}
	return buildDAVTarget(cleanPath, domain, rest, strings.Split(rest, "/"))
}

// parseRequestDAVTarget parses the Request-URI from its percent-encoded path,
// split only at the slashes it carries literally. A member segment written
// with %2F therefore names the one member whose name holds a slash, as the
// hrefs this server reports for such a member spell it (RFC 3986 §2.2).
// CleanPath stays the decoded path the handlers resolve the request by.
func parseRequestDAVTarget(r *http.Request) davTarget {
	cleanPath := cleanDAVPath(r.URL.Path)
	domain, rest, ok := splitDAVDomain(cleanDAVPath(r.URL.EscapedPath()))
	if !ok {
		return parseDAVTarget(cleanPath)
	}
	escaped := strings.Split(rest, "/")
	parts := make([]string, len(escaped))
	for i, segment := range escaped {
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return davTarget{CleanPath: cleanPath, Domain: domain}
		}
		parts[i] = decoded
	}
	return buildDAVTarget(cleanPath, domain, rest, parts)
}

// parseHrefDAVTarget is parseRequestDAVTarget for a percent-encoded DAV:href
// this server wrote.
func parseHrefDAVTarget(href string) davTarget {
	if !strings.Contains(href, "%") {
		return parseDAVTarget(href)
	}
	parsed, err := url.Parse(href)
	if err != nil {
		return parseDAVTarget(normalizeDAVHref(href))
	}
	return parseRequestDAVTarget(&http.Request{URL: parsed})
}

// splitDAVDomain finds the collection home a clean path lies in and returns
// the rest of the path below it.
func splitDAVDomain(cleanPath string) (davPathDomain, string, bool) {
	for _, domain := range []davPathDomain{davPathCalendar, davPathAddressBook} {
		prefix := prefixForDomain(domain)
		if cleanPath == prefix {
			return domain, "", true
		}
		if rest, ok := strings.CutPrefix(cleanPath, prefix+"/"); ok {
			return domain, rest, true
		}
	}
	return davPathUnknown, "", false
}

func buildDAVTarget(cleanPath string, domain davPathDomain, rest string, parts []string) davTarget {
	target := davTarget{CleanPath: cleanPath, Domain: domain}
	if rest == "" {
		target.Valid = true
		return target
	}
	if parts[0] == "" || strings.Contains(parts[0], "/") {
		return target
	}
	target.CollectionSegment = parts[0]
	if len(parts) == 1 {
		target.Valid = true
		return target
	}
	if len(parts) != 2 || parts[1] == "" {
		return target
	}
	target.MemberSegment = parts[1]
	target.ResourceName = memberNameFromSegment(parts[1], domain)
	if target.ResourceName == "" {
		return target
	}
	target.Resource = true
	target.Valid = true
	return target
}

// legacyMemberName is the name a release that stripped every extension stored
// a member written at segment under: the segment without its last extension.
func legacyMemberName(segment string) string {
	return strings.TrimSuffix(segment, path.Ext(segment))
}

// memberExtension is the extension a member's href carries in the collections
// of domain.
func memberExtension(domain davPathDomain) string {
	switch domain {
	case davPathCalendar:
		return ".ics"
	case davPathAddressBook:
		return ".vcf"
	}
	return ""
}

// memberNameFromSegment is the stored name of the member the decoded last path
// segment names. A member's href is its stored name followed by its
// collection's extension (objectHref), so the segment loses that extension,
// matched in any case, and nothing else: x.ics, x.ICS and x name one member,
// while x.txt and uid@host.example.com are names of their own.
func memberNameFromSegment(segment string, domain davPathDomain) string {
	extension := memberExtension(domain)
	if extension == "" || len(segment) < len(extension) {
		return segment
	}
	stem, suffix := segment[:len(segment)-len(extension)], segment[len(segment)-len(extension):]
	if strings.EqualFold(suffix, extension) {
		return stem
	}
	return segment
}

// addressableMemberName reports whether a stored member name has a path of
// its own: that the decoded href naming it, and the state path its ACL
// entries, locks and dead properties are kept at (MemberStatePath), survive
// path cleaning unaltered. A name holding no slash is one segment and does;
// ValidMemberName and refusedMemberName rule on "." and "..". A name holding a
// slash, which only a release before store.ValidMemberName could store, does
// only when every part between its slashes is a segment other than "", "."
// and "..": team/alice does, while team/../event is event once cleaned and
// team//alice is team/alice. Such a member would be authorized at the path
// of the other resource its own cleans to, so it is served at no URL and
// listed nowhere; the row must be renamed to be reached again.
func addressableMemberName(name string) bool {
	if !strings.Contains(name, "/") {
		return true
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

type davTargetContextKey struct{}

// withDAVTarget has parsedDAVTarget answer target for its path under the
// returned context, ahead of the Request-URI's own target: the way a report
// builds a resource an href names, whose escaped segments the decoded path
// has lost.
func withDAVTarget(ctx context.Context, target davTarget) context.Context {
	return context.WithValue(ctx, davTargetContextKey{}, target)
}

// parsedDAVTarget is the target parsed from the percent-encoded URI that
// rawPath decodes, where the context holds one for it, and otherwise the
// target parsed from rawPath itself.
func parsedDAVTarget(ctx context.Context, rawPath string) davTarget {
	cleanPath := cleanDAVPath(rawPath)
	if target, ok := ctx.Value(davTargetContextKey{}).(davTarget); ok && target.CleanPath == cleanPath {
		return target
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		if target, ok := state.primaryDAVTarget(cleanPath); ok {
			return target
		}
	}
	return parseDAVTarget(cleanPath)
}

// domainForPrefix is the domain of the collections under prefix.
func domainForPrefix(prefix string) davPathDomain {
	switch prefix {
	case calendarPrefix:
		return davPathCalendar
	case addressBookPrefix:
		return davPathAddressBook
	}
	return davPathUnknown
}

// prefixForDomain is the path prefix the collections of domain live under.
func prefixForDomain(domain davPathDomain) string {
	switch domain {
	case davPathCalendar:
		return calendarPrefix
	case davPathAddressBook:
		return addressBookPrefix
	}
	return ""
}

// isValidCalendarSlug validates calendar slugs for path safety.
// Slugs must: start/end with alphanumeric, contain only [a-z0-9-], be 1-64 chars.
func isValidCalendarSlug(slug string) bool {
	if len(slug) == 0 || len(slug) > 64 {
		return false
	}
	if slug[0] == '-' || slug[len(slug)-1] == '-' {
		return false
	}
	for _, ch := range slug {
		if !((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-') {
			return false
		}
	}
	return true
}
