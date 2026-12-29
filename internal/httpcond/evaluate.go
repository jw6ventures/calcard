package httpcond

import (
	"net/http"
	"strings"
	"time"
)

// Validators are the stored state of a resource that a request's
// preconditions are evaluated against: whether it exists, its strong entity
// tag, bare and empty when it has none, and its last modification date, zero
// when it has none.
type Validators struct {
	Exists       bool
	ETag         string
	LastModified time.Time
}

// Result is what a request's preconditions decide.
type Result int

const (
	// Proceed has the method performed as if no precondition were present.
	Proceed Result = iota
	// NotModified answers a GET or HEAD with 304.
	NotModified
	// PreconditionFailed answers the request with 412.
	PreconditionFailed
)

var conditionalFields = []string{"If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"}

// Present reports whether header carries a field Evaluate reads.
func Present(header http.Header) bool {
	for _, field := range conditionalFields {
		if ListField(header, field) != "" {
			return true
		}
	}
	return false
}

// Evaluate decides the If-Match, If-None-Match, If-Unmodified-Since and
// If-Modified-Since fields of a request with method against resource, in the
// order RFC 9110 §13.2.2 gives them. If-Match replaces If-Unmodified-Since and
// If-None-Match replaces If-Modified-Since; a date condition is ignored when
// its value is not one HTTP-date or the resource has no modification date. A
// failed If-None-Match or If-Modified-Since is NotModified for GET and HEAD;
// If-Modified-Since is read for no other method. The caller decides, by
// §13.2.1, whether the request would succeed without its preconditions before
// asking.
//
// A malformed If-None-Match (see parseList) is not read as a list that may or
// may not match, since a "*" past its garbage would go unread and a
// create-only write would overwrite. For a method other than GET and HEAD it
// fails; GET and HEAD, which change nothing, ignore it as an invalid field
// (§5.5) and are decided as if it were absent, so garbage never earns a 304.
// A malformed If-Match fails for every method, even when a well-formed tag
// ahead of its garbage matches (see ifMatchHolds).
func Evaluate(header http.Header, method string, resource Validators) Result {
	safe := method == http.MethodGet || method == http.MethodHead
	if ifMatch := ListField(header, "If-Match"); ifMatch != "" {
		if !ifMatchHolds(ifMatch, resource.ETag, resource.Exists) {
			return PreconditionFailed
		}
	} else if since, ok := conditionDate(header, "If-Unmodified-Since", resource); ok && modifiedAfter(resource, since) {
		return PreconditionFailed
	}
	var ifNoneMatch []member
	present, wellFormed := false, true
	if value := ListField(header, "If-None-Match"); value != "" {
		present = true
		ifNoneMatch, wellFormed = parseList(value)
	}
	switch {
	case present && !wellFormed && !safe:
		return PreconditionFailed
	case present && wellFormed:
		if resource.Exists && membersMatch(ifNoneMatch, resource.ETag, true) {
			return failedFor(safe)
		}
	case safe:
		if since, ok := conditionDate(header, "If-Modified-Since", resource); ok && !modifiedAfter(resource, since) {
			return NotModified
		}
	}
	return Proceed
}

func failedFor(safe bool) Result {
	if safe {
		return NotModified
	}
	return PreconditionFailed
}

// conditionDate parses the date condition field of header, reporting false when
// the condition is to be ignored. RFC 9110 §13.1.3 and §13.1.4 ignore one sent
// on several field lines, so no line is picked over another.
func conditionDate(header http.Header, field string, resource Validators) (time.Time, bool) {
	values := header.Values(field)
	if len(values) != 1 || resource.LastModified.IsZero() {
		return time.Time{}, false
	}
	since, err := http.ParseTime(strings.TrimSpace(values[0]))
	return since, err == nil
}

// modifiedAfter compares at the one-second precision of the Last-Modified
// value a client can have been sent.
func modifiedAfter(resource Validators, since time.Time) bool {
	return resource.LastModified.Truncate(time.Second).After(since)
}
