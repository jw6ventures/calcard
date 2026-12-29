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

// RFC 9110 §13.1.3 and §13.1.4 ignore a date condition with more than one
// member, whether its dates share a field line or not and whatever their order.
// The other conditions of the request are still decided.
func TestEvaluateIgnoresRepeatedDateConditions(t *testing.T) {
	modified := time.Date(2026, 11, 7, 10, 0, 0, 0, time.UTC)
	existing := Validators{Exists: true, ETag: "e1", LastModified: modified}
	before := modified.Add(-time.Hour).Format(http.TimeFormat)
	after := modified.Add(time.Hour).Format(http.TimeFormat)
	dateLines := []struct {
		name  string
		lines []string
	}{
		{name: "older first", lines: []string{before, after}},
		{name: "newer first", lines: []string{after, before}},
		{name: "older repeated", lines: []string{before, before}},
		{name: "newer repeated", lines: []string{after, after}},
		{name: "combined older first", lines: []string{before + ", " + after}},
		{name: "combined newer first", lines: []string{after + ", " + before}},
	}
	for _, tc := range []struct {
		name      string
		method    string
		dateField string
		tagField  string
		tag       string
		want      Result
	}{
		{name: "If-Modified-Since on GET", method: http.MethodGet, dateField: "If-Modified-Since", want: Proceed},
		{name: "If-Modified-Since on HEAD", method: http.MethodHead, dateField: "If-Modified-Since", want: Proceed},
		{name: "If-Modified-Since on PUT", method: http.MethodPut, dateField: "If-Modified-Since", want: Proceed},
		{name: "If-Unmodified-Since on GET", method: http.MethodGet, dateField: "If-Unmodified-Since", want: Proceed},
		{name: "If-Unmodified-Since on HEAD", method: http.MethodHead, dateField: "If-Unmodified-Since", want: Proceed},
		{name: "If-Unmodified-Since on PUT", method: http.MethodPut, dateField: "If-Unmodified-Since", want: Proceed},
		{name: "matching If-None-Match on GET", method: http.MethodGet, dateField: "If-Modified-Since", tagField: "If-None-Match", tag: `"e1"`, want: NotModified},
		{name: "stale If-Match on PUT", method: http.MethodPut, dateField: "If-Unmodified-Since", tagField: "If-Match", tag: `"stale"`, want: PreconditionFailed},
		{name: "matching If-None-Match on PUT", method: http.MethodPut, dateField: "If-Unmodified-Since", tagField: "If-None-Match", tag: `"e1"`, want: PreconditionFailed},
	} {
		for _, dates := range dateLines {
			t.Run(tc.name+"/"+dates.name, func(t *testing.T) {
				header := http.Header{}
				for _, line := range dates.lines {
					header.Add(tc.dateField, line)
				}
				if tc.tagField != "" {
					header.Set(tc.tagField, tc.tag)
				}
				if got := Evaluate(header, tc.method, existing); got != tc.want {
					t.Fatalf("Evaluate(%s %v) = %v, want %v", tc.method, header, got, tc.want)
				}
			})
		}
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
