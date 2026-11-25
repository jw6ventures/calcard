package dav

import (
	"net/http"
	"testing"
)

// RFC 9110 §8.8.3 lets an opaque-tag hold ',' and '*', so `"x,*,y"` is one
// entity-tag naming no stored object, not a list holding the any-resource
// "*". An If-Match carrying only it fails on an existing object and an
// If-None-Match carrying only it holds there.
func TestRFC9110_QuotedEntityTagHoldingStarIsNotAWildcard(t *testing.T) {
	const tag = `"x,*,y"`
	for _, d := range conditionalDomains {
		for _, tc := range []struct {
			name   string
			method string
			header map[string]string
			want   int
		}{
			{name: "PUT If-Match", method: http.MethodPut, header: map[string]string{"If-Match": tag}, want: http.StatusPreconditionFailed},
			{name: "DELETE If-Match", method: http.MethodDelete, header: map[string]string{"If-Match": tag}, want: http.StatusPreconditionFailed},
			{name: "PUT If-Match with current tag after it", method: http.MethodPut, header: map[string]string{"If-Match": tag + `, "` + conditionalETag + `"`}, want: http.StatusNoContent},
			{name: "PUT If-None-Match", method: http.MethodPut, header: map[string]string{"If-None-Match": tag}, want: http.StatusNoContent},
			{name: "GET If-None-Match", method: http.MethodGet, header: map[string]string{"If-None-Match": tag}, want: http.StatusOK},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				body := ""
				if tc.method == http.MethodPut {
					body = d.changed()
					tc.header = d.withContentType(tc.header)
				}
				f.assertOutcome(t, f.serve(tc.method, d.member("event"), body, tc.header), tc.want, before)
			})
		}
	}
}

// An If-None-Match holding a malformed member cannot be read past it, where a
// "*" may sit, so a create-only PUT carrying `"junk"x, *` is refused rather
// than overwriting the stored object, and a GET carrying it is served as if
// it were absent rather than answered 304.
func TestRFC9110_MalformedIfNoneMatchFailsClosed(t *testing.T) {
	const garbage = `"junk"x, *`
	for _, d := range conditionalDomains {
		for _, tc := range []struct {
			name   string
			method string
			target string
			want   int
		}{
			{name: "PUT existing", method: http.MethodPut, target: "event", want: http.StatusPreconditionFailed},
			{name: "PUT absent", method: http.MethodPut, target: "fresh", want: http.StatusPreconditionFailed},
			{name: "DELETE existing", method: http.MethodDelete, target: "event", want: http.StatusPreconditionFailed},
			{name: "GET existing", method: http.MethodGet, target: "event", want: http.StatusOK},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				header := map[string]string{"If-None-Match": garbage}
				body := ""
				if tc.method == http.MethodPut {
					body = d.changed()
					if tc.target != "event" {
						body = d.body(tc.target)
					}
					header = d.withContentType(header)
				}
				f.assertOutcome(t, f.serve(tc.method, d.member(tc.target), body, header), tc.want, before)
			})
		}
	}
}
