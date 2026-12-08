package dav

import (
	"net/http"
)

// calendarObjectFault is a failed RFC 4791 §5.3.2.1 precondition together with
// the status §1.3 assigns it: 403 when repeating the request can only fail
// again, 409 when the user can resolve the conflict and resubmit. cause, when
// set, is the specific reason a caller outside DAV can test for; the DAV
// response is decided by status and conditions alone.
type calendarObjectFault struct {
	status     int
	conditions []string
	cause      error
}

func invalidCalendarData() *calendarObjectFault {
	return &calendarObjectFault{status: http.StatusForbidden, conditions: []string{"valid-calendar-data"}}
}

func invalidCalendarObjectResource() *calendarObjectFault {
	return &calendarObjectFault{status: http.StatusForbidden, conditions: []string{"valid-calendar-object-resource"}}
}

func writeCalendarObjectFault(w http.ResponseWriter, fault *calendarObjectFault) {
	if fault == nil {
		return
	}
	writeCalDAVErrorMulti(w, fault.status, fault.conditions...)
}
