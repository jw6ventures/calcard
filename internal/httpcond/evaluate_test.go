package httpcond

import (
	"net/http"
	"testing"
	"time"
)

// RFC 9110 §13.2.2 orders the four fields, lets If-Match and If-None-Match
// replace the date conditions, and answers a failed If-None-Match or
// If-Modified-Since with 304 only for GET and HEAD.
func TestEvaluateFollowsTheRFC9110Order(t *testing.T) {
	modified := time.Date(2026, 11, 7, 10, 0, 0, 500_000_000, time.UTC)
	existing := Validators{Exists: true, ETag: "e1", LastModified: modified}
	before := modified.Add(-time.Hour).Format(http.TimeFormat)
	at := modified.Format(http.TimeFormat)
	after := modified.Add(time.Hour).Format(http.TimeFormat)
	for _, tc := range []struct {
		name     string
		method   string
		header   map[string]string
		resource Validators
		want     Result
	}{
		{name: "no conditions", method: http.MethodPut, resource: existing, want: Proceed},
		{name: "If-Match holds", method: http.MethodPut, header: map[string]string{"If-Match": `"e1"`}, resource: existing, want: Proceed},
		{name: "If-Match fails", method: http.MethodPut, header: map[string]string{"If-Match": `"stale"`}, resource: existing, want: PreconditionFailed},
		{name: "If-Match fails on GET", method: http.MethodGet, header: map[string]string{"If-Match": `"stale"`}, resource: existing, want: PreconditionFailed},
		{name: "If-Match star on an absent resource", method: http.MethodPut, header: map[string]string{"If-Match": "*"}, want: PreconditionFailed},
		{name: "If-Match weak tag", method: http.MethodPut, header: map[string]string{"If-Match": `W/"e1"`}, resource: existing, want: PreconditionFailed},
		{name: "If-Unmodified-Since earlier", method: http.MethodDelete, header: map[string]string{"If-Unmodified-Since": before}, resource: existing, want: PreconditionFailed},
		{name: "If-Unmodified-Since equal to Last-Modified", method: http.MethodDelete, header: map[string]string{"If-Unmodified-Since": at}, resource: existing, want: Proceed},
		{name: "If-Unmodified-Since later", method: http.MethodDelete, header: map[string]string{"If-Unmodified-Since": after}, resource: existing, want: Proceed},
		{name: "If-Unmodified-Since invalid", method: http.MethodDelete, header: map[string]string{"If-Unmodified-Since": "yesterday"}, resource: existing, want: Proceed},
		{name: "If-Unmodified-Since as a list", method: http.MethodDelete, header: map[string]string{"If-Unmodified-Since": before + ", " + after}, resource: existing, want: Proceed},
		{name: "If-Unmodified-Since ignored beside If-Match", method: http.MethodDelete, header: map[string]string{"If-Match": `"e1"`, "If-Unmodified-Since": before}, resource: existing, want: Proceed},
		{name: "If-Unmodified-Since without a modification date", method: http.MethodDelete, header: map[string]string{"If-Unmodified-Since": before}, resource: Validators{Exists: true, ETag: "e1"}, want: Proceed},
		{name: "If-None-Match matches on GET", method: http.MethodGet, header: map[string]string{"If-None-Match": `"e1"`}, resource: existing, want: NotModified},
		{name: "If-None-Match weak match on HEAD", method: http.MethodHead, header: map[string]string{"If-None-Match": `W/"e1"`}, resource: existing, want: NotModified},
		{name: "If-None-Match star on GET", method: http.MethodGet, header: map[string]string{"If-None-Match": "*"}, resource: existing, want: NotModified},
		{name: "If-None-Match other tag on GET", method: http.MethodGet, header: map[string]string{"If-None-Match": `"other"`}, resource: existing, want: Proceed},
		{name: "If-None-Match matches on PUT", method: http.MethodPut, header: map[string]string{"If-None-Match": "*"}, resource: existing, want: PreconditionFailed},
		{name: "If-None-Match star on an absent resource", method: http.MethodPut, header: map[string]string{"If-None-Match": "*"}, want: Proceed},
		{name: "If-Match fails before If-None-Match matches", method: http.MethodGet, header: map[string]string{"If-Match": `"stale"`, "If-None-Match": `"e1"`}, resource: existing, want: PreconditionFailed},
		{name: "If-Unmodified-Since fails before If-None-Match matches", method: http.MethodGet, header: map[string]string{"If-Unmodified-Since": before, "If-None-Match": `"e1"`}, resource: existing, want: PreconditionFailed},
		{name: "If-Modified-Since equal to Last-Modified", method: http.MethodGet, header: map[string]string{"If-Modified-Since": at}, resource: existing, want: NotModified},
		{name: "If-Modified-Since earlier", method: http.MethodGet, header: map[string]string{"If-Modified-Since": before}, resource: existing, want: Proceed},
		{name: "If-Modified-Since ignored beside If-None-Match", method: http.MethodGet, header: map[string]string{"If-None-Match": `"other"`, "If-Modified-Since": at}, resource: existing, want: Proceed},
		{name: "If-Modified-Since ignored on PUT", method: http.MethodPut, header: map[string]string{"If-Modified-Since": at}, resource: existing, want: Proceed},
		{name: "If-Modified-Since invalid", method: http.MethodGet, header: map[string]string{"If-Modified-Since": "soon"}, resource: existing, want: Proceed},
		{name: "If-Modified-Since without a modification date", method: http.MethodGet, header: map[string]string{"If-Modified-Since": at}, resource: Validators{Exists: true, ETag: "e1"}, want: Proceed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			for key, value := range tc.header {
				header.Set(key, value)
			}
			if got := Evaluate(header, tc.method, tc.resource); got != tc.want {
				t.Fatalf("Evaluate(%s %v, %+v) = %v, want %v", tc.method, tc.header, tc.resource, got, tc.want)
			}
		})
	}
}

// Present reports whether a request carries any field Evaluate reads, so a
// request without one need not load the state they are evaluated against.
func TestPresentNamesTheConditionalFields(t *testing.T) {
	for _, field := range []string{"If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if !Present(http.Header{field: {"x"}}) {
			t.Errorf("Present ignores %s", field)
		}
	}
	if Present(http.Header{"If": {"(<urn:x>)"}, "Range": {"bytes=0-1"}}) {
		t.Error("Present reports a field Evaluate does not read")
	}
}
