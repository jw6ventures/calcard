package dav

import (
	"fmt"
	"net/http"
	"strings"
)

// isValidConditionName reports whether s spells a precondition or
// postcondition element name. The DAV:, CalDAV and CardDAV namespaces are each
// reserved for the elements their specifications define -- RFC 4918 §16,
// RFC 4791 §1.2, RFC 6352 §10 -- so a name outside this shape names no
// condition and cannot be written into any of them.
func isValidConditionName(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i, ch := range s {
		if i == 0 {
			if ch < 'a' || ch > 'z' {
				return false
			}
		} else {
			if !((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-') {
				return false
			}
		}
	}
	return true
}

// writeDAVError writes a DAV:-namespace precondition error body (RFC 4918 §16),
// e.g. DAV:supported-report or DAV:propfind-finite-depth.
func writeDAVError(w http.ResponseWriter, status int, condition string) {
	writeConditionError(w, status, namespaceDAV, condition)
}

// writeConditionError answers a precondition or postcondition failure with the
// named elements of one namespace under a top-level DAV:error, the placement
// RFC 4918 §16 and RFC 4791 §1.3 both require outside a multistatus.
func writeConditionError(w http.ResponseWriter, status int, namespace string, conditions ...string) {
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(status)
	_, _ = fmt.Fprint(w, buildConditionErrorXML(namespace, conditions))
}

// buildConditionErrorXML renders the DAV:error body. A name that is no
// condition name is dropped rather than replaced with a placeholder: each
// namespace is reserved for the elements its specification defines, and an
// invented one would violate that while telling the client nothing the status
// does not.
func buildConditionErrorXML(namespace string, conditions []string) string {
	// One namespace per body, so one prefix covers every condition in it. The
	// DAV: declaration belongs to the error element itself, and a DAV:
	// condition reuses it rather than binding a second prefix to the same URI.
	prefix := "C"
	var builder strings.Builder
	builder.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:"`)
	if namespace == namespaceDAV {
		prefix = "D"
	} else {
		fmt.Fprintf(&builder, ` xmlns:%s=%q`, prefix, namespace)
	}
	builder.WriteString(">")
	for _, condition := range conditions {
		if !isValidConditionName(condition) {
			continue
		}
		fmt.Fprintf(&builder, "<%s:%s/>", prefix, condition)
	}
	builder.WriteString("</D:error>")
	return builder.String()
}
