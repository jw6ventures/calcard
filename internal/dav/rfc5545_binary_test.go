package dav

import (
	"testing"
)

// RFC 5545 §3.2.7: a VALUE=BINARY property "MUST" say ENCODING=BASE64, and
// §3.3.1 makes its value base64, so an inline attachment or RFC 7986 IMAGE
// without the parameter or with an undecodable payload is corrupt data other
// clients fail on, and is refused.
func TestInlineBinaryMustBeBase64(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"ATTACH without ENCODING": buildCalendarObject(buildVEvent("binary",
			"ATTACH;VALUE=BINARY;FMTTYPE=text/plain:SGVsbG8=")),
		"ATTACH payload not base64": buildCalendarObject(buildVEvent("binary",
			"ATTACH;ENCODING=BASE64;VALUE=BINARY:@@@")),
		"ENCODING=BASE64 on an undecodable value": buildCalendarObject(buildVEvent("binary",
			"ATTACH;FMTTYPE=text/plain;ENCODING=BASE64;VALUE=BINARY:SGVsbG8=!")),
		"calendar IMAGE payload not base64": calendarWithProperties("binary", "IMAGE;VALUE=BINARY:@@@"),
		"event IMAGE without ENCODING": buildCalendarObject(buildVEvent("binary",
			"IMAGE;VALUE=BINARY;FMTTYPE=image/png:iVBORw0KGgo=")),
	})
}

// Well-formed inline binary, padded or not, is stored as sent, and an object
// the store already holds is copied or moved as it is whatever its binary
// values say.
func TestWellFormedInlineBinaryIsStoredVerbatim(t *testing.T) {
	for _, line := range []string{
		"ATTACH;FMTTYPE=text/plain;ENCODING=BASE64;VALUE=BINARY:SGVsbG8=",
		"ATTACH;FMTTYPE=text/plain;ENCODING=base64;VALUE=binary:SGVsbG8",
		"IMAGE;VALUE=BINARY;ENCODING=BASE64;FMTTYPE=image/png:iVBORw0KGgo=",
	} {
		body := buildCalendarObject(buildVEvent("binary", line))
		h, repo := writableCalendarServer()
		rr := mustPutCalendarObject(t, h, "binary.ics", body)
		assertStoredVerbatim(t, rr, repo, "binary", body)
	}
	if _, fault := validateTransferredCalendarObject(calendarWithProperties("stored", "IMAGE;VALUE=BINARY:@@@"), nil, nil); fault != nil {
		t.Errorf("transfer refused a stored object over its binary value: %+v", fault)
	}
}
