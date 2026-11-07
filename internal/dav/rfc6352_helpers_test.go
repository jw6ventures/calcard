package dav

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func newAddressBookPutRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodPut, path, body)
	req.Header.Set("Content-Type", "text/vcard")
	return req
}

func buildVCard(version string, lines ...string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCARD\r\n")
	b.WriteString("VERSION:")
	b.WriteString(version)
	b.WriteString("\r\n")
	for _, line := range lines {
		b.WriteString(line)
		b.WriteString("\r\n")
	}
	b.WriteString("END:VCARD\r\n")
	return b.String()
}

func assertCardDAVErrorBody(t *testing.T, body, expected string) {
	t.Helper()
	if !strings.Contains(body, expected) {
		t.Errorf("Expected CardDAV error body to include %q, got: %s", expected, body)
	}
}

func assertCardDAVPreconditionStatus(t *testing.T, rr *httptest.ResponseRecorder, expectedStatus int, expectedPrecondition string) {
	t.Helper()
	if rr.Code != expectedStatus {
		t.Fatalf("expected status %d with %s precondition, got %d: %s", expectedStatus, expectedPrecondition, rr.Code, rr.Body.String())
	}
	assertCardDAVErrorBody(t, rr.Body.String(), expectedPrecondition)
}

// propstatHasStatus and extractPropInt probe response XML with regular
// expressions and match element names without their namespaces; the
// namespace-aware helpers in dav_xml_assert_test.go do not.
func propstatHasStatus(body, prop string, statusCode int) bool {
	pattern := fmt.Sprintf(`(?s)<[^>]*propstat[^>]*>.*?<[^>]*%s[^>]*>.*?<[^>]*status[^>]*>HTTP/1.1 %d`,
		regexp.QuoteMeta(prop), statusCode)
	re := regexp.MustCompile(pattern)
	return re.MatchString(body)
}

func extractPropInt(body, prop string) (int, bool) {
	pattern := fmt.Sprintf(`(?s)<[^>]*%s[^>]*>\s*([0-9]+)\s*<`, regexp.QuoteMeta(prop))
	re := regexp.MustCompile(pattern)
	match := re.FindStringSubmatch(body)
	if len(match) < 2 {
		return 0, false
	}
	value, err := strconv.Atoi(match[1])
	if err != nil {
		return 0, false
	}
	return value, true
}
