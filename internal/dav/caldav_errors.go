package dav

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"strings"
)

// writeCalDAVError answers a CalDAV precondition or postcondition failure with
// the condition element under a top-level DAV:error, as RFC 4791 §1.3 requires.
func writeCalDAVError(w http.ResponseWriter, status int, condition string) {
	writeConditionError(w, status, namespaceCalDAV, condition)
}

func writeCalDAVErrorMulti(w http.ResponseWriter, status int, conditions ...string) {
	if len(conditions) == 0 {
		w.WriteHeader(status)
		return
	}
	writeConditionError(w, status, namespaceCalDAV, conditions...)
}

// writeUIDConflict answers the no-uid-conflict precondition of RFC 4791
// §5.3.2.1 (namespace CalDAV) or RFC 6352 §6.3.2.1 (namespace CardDAV), whose
// DAV:href child names the resource already using the submitted UID. The
// status is 409: the user can remove or rename that resource and resubmit.
// Callers resolve the conflicting resource first, because DAV:href is part of
// the precondition's content model. Each namespace keeps its own literal
// body, so the binding of C stays beside the element it qualifies.
func writeUIDConflict(w http.ResponseWriter, namespace, conflictHref string) {
	var href strings.Builder
	_ = xml.EscapeText(&href, []byte(conflictHref))
	open, end := `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><C:no-uid-conflict><D:href>`, `</D:href></C:no-uid-conflict></D:error>`
	if namespace == namespaceCardDAV {
		open, end = `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><C:no-uid-conflict><D:href>`, `</D:href></C:no-uid-conflict></D:error>`
	}
	writeXML(w, http.StatusConflict, open+href.String()+end)
}

// writeCalDAVSupportedFilter answers the CALDAV:supported-filter precondition
// of RFC 4791 §7.8.8, whose content model is (comp-filter*, prop-filter*,
// param-filter*): §7.8 asks the server to name the filter elements it could not
// honour, so the offending ones are echoed back with their name attributes.
func writeCalDAVSupportedFilter(w http.ResponseWriter, offending []filterElementRef) {
	var body strings.Builder
	body.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><C:supported-filter>`)
	for _, ref := range offending {
		if !isValidConditionName(ref.Element) {
			continue
		}
		var escaped strings.Builder
		if err := xml.EscapeText(&escaped, []byte(ref.Name)); err != nil {
			continue
		}
		fmt.Fprintf(&body, `<C:%s name="%s"/>`, ref.Element, escaped.String())
	}
	body.WriteString(`</C:supported-filter></D:error>`)
	writeXML(w, http.StatusForbidden, body.String())
}

// writeNumberOfMatchesWithinLimits answers the DAV:number-of-matches-within-limits
// postcondition RFC 4791 §7.8 and §7.10 place on calendar-query and
// free-busy-query. §1.3 fixes the status at 403: the limits are the server's own
// and no resubmission of the same report can bring the match set inside them.
// The client narrows its filter or its time-range instead.
func writeNumberOfMatchesWithinLimits(w http.ResponseWriter) {
	writeDAVError(w, http.StatusForbidden, conditionNumberOfMatchesWithinLimits)
}
