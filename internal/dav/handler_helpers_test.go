package dav

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newCalendarPutRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodPut, path, body)
	req.Header.Set("Content-Type", "text/calendar")
	return req
}

func davResponseForHref(t *testing.T, body, href string) string {
	t.Helper()
	hrefIndex := strings.Index(body, ">"+href+"</d:href>")
	if hrefIndex < 0 {
		t.Fatalf("response for href %q not found in %s", href, body)
	}
	start := strings.LastIndex(body[:hrefIndex], "<d:response>")
	endOffset := strings.Index(body[hrefIndex:], "</d:response>")
	if start < 0 || endOffset < 0 {
		t.Fatalf("malformed response for href %q in %s", href, body)
	}
	return body[start : hrefIndex+endOffset+len("</d:response>")]
}

type errReader struct{}

func (errReader) Read(p []byte) (int, error) { return 0, errors.New("boom") }

func ptrTime(t time.Time) *time.Time {
	return &t
}
