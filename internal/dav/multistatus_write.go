package dav

import (
	"encoding/xml"
	"errors"
	"net/http"
)

// newMultistatus builds a multistatus payload with the full set of namespace
// declarations every DAV response in this package uses. An empty syncToken
// omits the sync-token element.
func newMultistatus(responses []response, syncToken string) multistatus {
	return multistatus{
		XMLName:   xml.Name{Space: "DAV:", Local: "multistatus"},
		XmlnsD:    "DAV:",
		XmlnsC:    "urn:ietf:params:xml:ns:caldav",
		XmlnsA:    "urn:ietf:params:xml:ns:carddav",
		XmlnsCS:   "http://calendarserver.org/ns/",
		XmlnsICAL: "http://apple.com/ns/ical/",
		SyncToken: syncToken,
		Response:  responses,
	}
}

func writeMultiStatus(w http.ResponseWriter, payload multistatus) {
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)
	_ = xml.NewEncoder(w).Encode(payload)
}

func (h *DavServer) writeBoundedMultiStatus(w http.ResponseWriter, payload multistatus) {
	maxResponses, maxBytes := h.multistatusLimits()
	if maxResponses <= 0 {
		maxResponses = defaultMaxMultistatusResponses
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxMultistatusBytes
	}
	if len(payload.Response) > maxResponses {
		writeInsufficientStorage(w)
		return
	}

	buf := &boundedXMLBuffer{limit: maxBytes}
	if err := xml.NewEncoder(buf).Encode(payload); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, errMultistatusTooLarge) {
			status = http.StatusInsufficientStorage
		}
		http.Error(w, http.StatusText(status), status)
		return
	}
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = w.Write(buf.Bytes())
}
