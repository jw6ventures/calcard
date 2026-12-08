package dav

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"strings"
)

func writeCardDAVPrecondition(w http.ResponseWriter, status int, condition string) {
	writeConditionError(w, status, namespaceCardDAV, condition)
}

// writeCardDAVUIDConflict writes a no-uid-conflict error response including the
// href of the conflicting resource per RFC 6352 §6.3.2.1.
func writeCardDAVUIDConflict(w http.ResponseWriter, conflictHref string) {
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusConflict)
	var escaped strings.Builder
	if err := xml.EscapeText(&escaped, []byte(conflictHref)); err != nil {
		conflictHref = ""
	} else {
		conflictHref = escaped.String()
	}
	fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><C:no-uid-conflict><D:href>%s</D:href></C:no-uid-conflict></D:error>`, conflictHref)
}
