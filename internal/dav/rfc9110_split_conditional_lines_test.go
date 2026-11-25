package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
)

// RFC 9110 §5.2-§5.3: If-Match and If-None-Match are list-based, so a request
// splitting one across field lines is decided as if its lines were one
// comma-separated list.
func TestRFC9110_SplitConditionalFieldLines(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method string
		field  string
		want   int
	}{
		{name: "GET If-None-Match", method: http.MethodGet, field: "If-None-Match", want: http.StatusNotModified},
		{name: "PUT If-Match", method: http.MethodPut, field: "If-Match", want: http.StatusNoContent},
		{name: "PUT If-None-Match", method: http.MethodPut, field: "If-None-Match", want: http.StatusPreconditionFailed},
	} {
		for _, d := range conditionalDomains {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				var body string
				if tc.method == http.MethodPut {
					body = d.changed()
				}
				req := httptest.NewRequest(tc.method, d.member("event"), strings.NewReader(body))
				if body != "" {
					req.Header.Set("Content-Type", d.contentType)
				}
				req.Header.Add(tc.field, `"old"`)
				req.Header.Add(tc.field, `"`+conditionalETag+`"`)
				rr := httptest.NewRecorder()
				f.h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), conditionalOwner)))
				f.assertOutcome(t, rr, tc.want, before)
			})
		}
	}
}
