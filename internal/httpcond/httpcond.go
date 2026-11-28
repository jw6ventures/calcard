// Package httpcond evaluates the If-Match and If-None-Match request headers
// against a stored entity tag as RFC 9110 section 13.1 defines them, so every
// write path decides them alike.
package httpcond

import (
	"net/http"
	"slices"
	"strings"
)

// ListField returns the combined value of the list-valued field name in h.
// RFC 9110 §5.3 makes repeated field lines of a list-based field such as
// If-Match or If-None-Match one comma-separated list, while Header.Get reads
// only the first line, so every reader of those fields goes through here.
func ListField(h http.Header, name string) string {
	var parts []string
	for _, value := range h.Values(name) {
		if value = strings.TrimSpace(value); value != "" {
			parts = append(parts, value)
		}
	}
	return strings.Join(parts, ", ")
}

// MatchesAny reports whether an If-Match or If-None-Match value is, or once its
// field lines are combined contains, the member "*", which matches any
// existing resource (RFC 9110 §13.1.1-§13.1.2). Only a bare "*" member counts:
// a "*" inside a quoted entity-tag such as "left,*,right" is part of that tag
// (RFC 9110 §8.8.3), and a member merely starting with "*" is malformed.
func MatchesAny(headerValue string) bool {
	members, _ := parseList(headerValue)
	return slices.ContainsFunc(members, func(m member) bool { return m.any })
}

// Check reports whether a state-changing request's If-Match and If-None-Match
// headers hold for a resource that exists or not, with entity tag etag. Both
// are evaluated. If-Match uses the strong comparison and fails where the
// resource is absent; If-None-Match uses the weak comparison and constrains
// only a resource that exists. "*" matches any resource that exists, and a
// list matches when any of its tags does. An empty header is absent. A
// malformed If-Match or If-None-Match fails, whether or not the resource
// exists and whatever well-formed members precede the garbage, as Evaluate
// has it fail for a method other than GET and HEAD.
func Check(ifMatch, ifNoneMatch, etag string, exists bool) bool {
	if ifMatch = strings.TrimSpace(ifMatch); ifMatch != "" && !ifMatchHolds(ifMatch, etag, exists) {
		return false
	}
	if ifNoneMatch = strings.TrimSpace(ifNoneMatch); ifNoneMatch != "" {
		members, ok := parseList(ifNoneMatch)
		if !ok || exists && membersMatch(members, etag, true) {
			return false
		}
	}
	return true
}

// ifMatchHolds reports whether the non-empty If-Match value holds for a
// resource that exists or not, with entity tag etag: the resource exists, the
// value is well-formed, and one of its members is "*" or strongly matches
// etag (RFC 9110 §13.1.1). Stored ETags are strong, so a weak candidate
// (W/"...") never matches under the strong comparison (§8.8.3.2). A malformed
// value fails even when a well-formed member ahead of its garbage matches:
// the client sent a condition the server cannot read whole, and a
// state-changing request must not proceed on part of it.
func ifMatchHolds(ifMatch, etag string, exists bool) bool {
	members, ok := parseList(ifMatch)
	return ok && exists && membersMatch(members, etag, false)
}

// Malformed reports whether an If-Match or If-None-Match value holds a member
// that is not well-formed, which parseList stops reading at.
func Malformed(headerValue string) bool {
	_, ok := parseList(headerValue)
	return !ok
}

// membersMatch reports whether any of members matches etag: "*" always, a
// non-empty tag when it is etag and, unless allowWeak, strong.
func membersMatch(members []member, etag string, allowWeak bool) bool {
	return slices.ContainsFunc(members, func(m member) bool {
		return m.any || (m.opaque != "" && m.opaque == etag && (allowWeak || !m.weak))
	})
}

// EntityTags parses an If-Match or If-None-Match value into the opaque-tags it
// names, without their quotes, dropping weak ones where the comparison is
// strong. A bare "*" is not an entity tag but the any-resource member
// MatchesAny reports, so it is left out; a quoted "*" is an ordinary tag. An
// empty opaque-tag ("") is left out too: a stored resource's tag is never
// empty, so it names nothing, and an empty stored tag means the resource has
// none and must not be matched by it.
func EntityTags(headerValue string, allowWeak bool) []string {
	var tags []string
	members, _ := parseList(headerValue)
	for _, m := range members {
		if m.any || m.opaque == "" || (m.weak && !allowWeak) {
			continue
		}
		tags = append(tags, m.opaque)
	}
	return tags
}

// member is one element of an If-Match or If-None-Match list: either the "*"
// form or an entity-tag with its opaque-tag unquoted.
type member struct {
	any    bool
	weak   bool
	opaque string
}

// parseList reads an If-Match or If-None-Match value as the list RFC 9110
// §13.1.1-§13.1.2 define, "*" / #entity-tag, with the list syntax of §5.6.1:
// members are separated by commas with optional whitespace around them, and
// empty elements are ignored. An entity-tag is [W/] DQUOTE *etagc DQUOTE
// (§8.8.3); etagc includes ',' and '*', so a comma inside the quotes belongs
// to the tag rather than separating members.
//
// An unquoted member is read as a bare opaque-tag running up to the next comma
// or whitespace, weak when it carries the W/ prefix and strong otherwise. RFC
// 9110 does not allow it, but the web UI posts a stored ETag unquoted as its
// If-Match, and it can never be the "*" form. W/e1 is the weak tag e1, as it
// was before the list was parsed by this grammar, so an If-None-Match: W/e1
// still refuses to overwrite the resource whose ETag is e1, and an If-Match
// still never matches it.
//
// Parsing stops at the first malformed member, such as an unterminated quoted
// tag, a character etagc excludes, a W/ with no tag after it, or anything but
// whitespace or a comma after a member, because where such a member ends
// cannot be known, and reports the list malformed. That member and everything
// after it name nothing, so garbage is never read as "*" or as a tag. Neither
// header can be decided on the well-formed members ahead of the garbage
// without failing open: If-Match would be satisfied by part of a condition
// the client sent, and If-None-Match would miss a "*" past the garbage. So
// callers act on the malformed report instead (see Check and Evaluate).
//
// "*" must stand alone: the grammar is "*" / #entity-tag, so a list that
// pairs "*" with an entity-tag or repeats it, including one combined by
// ListField from separate field lines, is malformed and names nothing at all.
// Reading such a list as "*" would let If-Match: "stale", * proceed on any
// resource that exists.
func parseList(value string) ([]member, bool) {
	var members []member
	sawAny := false
	rest := value
	for {
		rest = strings.TrimLeft(rest, " \t,")
		if rest == "" {
			return members, true
		}
		m, after, ok := scanMember(rest)
		if !ok {
			return members, false
		}
		if after = strings.TrimLeft(after, " \t"); after != "" && after[0] != ',' {
			return members, false
		}
		if sawAny || (m.any && len(members) > 0) {
			return nil, false
		}
		sawAny = m.any
		members = append(members, m)
		rest = after
	}
}

// scanMember reads the list member s starts with, returning it and the text
// after it, or false when s does not start with a well-formed member.
func scanMember(s string) (member, string, bool) {
	if s[0] == '*' {
		return member{any: true}, s[1:], true
	}
	weak := strings.HasPrefix(s, "W/")
	if weak {
		if s = s[2:]; s == "" {
			return member{}, "", false
		}
	}
	if s[0] == '"' {
		for i := 1; i < len(s); i++ {
			switch c := s[i]; {
			case c == '"':
				return member{weak: weak, opaque: s[1:i]}, s[i+1:], true
			case !isETagChar(c):
				return member{}, "", false
			}
		}
		return member{}, "", false
	}
	end := 0
	for end < len(s) && s[end] != ',' && isETagChar(s[end]) {
		end++
	}
	if end == 0 {
		return member{}, "", false
	}
	return member{weak: weak, opaque: s[:end]}, s[end:], true
}

// isETagChar reports whether c is an etagc of RFC 9110 §8.8.3: %x21 / %x23-7E
// / obs-text, so neither DQUOTE, whitespace, nor a control character.
func isETagChar(c byte) bool {
	return c == 0x21 || (c >= 0x23 && c <= 0x7e) || c >= 0x80
}
