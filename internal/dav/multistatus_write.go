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
	startXML(w, http.StatusMultiStatus)
	_ = xml.NewEncoder(w).Encode(payload)
}

func (h *DavServer) writeBoundedMultiStatus(w http.ResponseWriter, payload multistatus) {
	maxResponses, _ := h.multistatusLimits()
	if len(payload.Response) > maxResponses {
		writeInsufficientStorage(w)
		return
	}
	h.writeBoundedXML(w, http.StatusMultiStatus, payload)
}

// writeBoundedXML answers status with payload encoded in full before the
// status is committed, so a payload over the multistatus byte ceiling answers
// 507 instead of a truncated document.
func (h *DavServer) writeBoundedXML(w http.ResponseWriter, status int, payload any) {
	_, maxBytes := h.multistatusLimits()
	buf := &boundedXMLBuffer{limit: maxBytes}
	if err := xml.NewEncoder(buf).Encode(payload); err != nil {
		failure := http.StatusInternalServerError
		if errors.Is(err, errMultistatusTooLarge) {
			failure = http.StatusInsufficientStorage
		}
		http.Error(w, http.StatusText(failure), failure)
		return
	}
	startXML(w, status)
	_, _ = w.Write(buf.Bytes())
}
