package dav

import (
	"encoding/xml"
)

// The CALDAV:free-busy-query body of RFC 4791 §9.11 and the Depth value that
// scopes it. The calendaring REPORT bodies that carry a property selector are
// read in report_calendar_grammar.go; this one carries none, so its whole
// content model fits here.

// freeBusyQueryRequest is the CALDAV:free-busy-query body of RFC 4791 §9.11:
// <!ELEMENT free-busy-query (time-range)>. The element admits exactly one
// child, so a CALDAV:filter is malformed rather than a second place to look for
// the range.
type freeBusyQueryRequest struct {
	TimeRange *timeRange
}

func parseFreeBusyQueryRequest(body []byte) (*freeBusyQueryRequest, *reportGrammarFault) {
	decoder, start, fault := openReportBody(body, calDAVQName(reportNameFreeBusyQuery))
	if fault != nil {
		return nil, fault
	}
	if fault := checkAttributes(start, "CALDAV:free-busy-query", malformedReport); fault != nil {
		return nil, fault
	}
	request := &freeBusyQueryRequest{}
	fault = walkElementChildren(decoder, start, "CALDAV:free-busy-query", malformedReport, func(dec *xml.Decoder, child xml.StartElement) *reportGrammarFault {
		if child.Name != calDAVQName("time-range") {
			return malformedReport("CALDAV:free-busy-query carries unexpected %s", xmlNameString(child.Name))
		}
		if request.TimeRange != nil {
			return malformedReport("CALDAV:free-busy-query carries more than one CALDAV:time-range")
		}
		tr, fault := decodeTimeRange(dec, child)
		if fault != nil {
			return fault
		}
		request.TimeRange = tr
		return nil
	})
	if fault != nil {
		return nil, fault
	}
	if request.TimeRange == nil {
		return nil, malformedReport("CALDAV:free-busy-query carries no CALDAV:time-range")
	}
	return request, nil
}
