package dav

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// RFC 9110 §13.1.3 and §13.1.4: a date condition sent on more than one field
// line is ignored whatever the order of its dates, so it neither answers a read
// with 304 nor refuses a write.
func TestRFC9110_RepeatedDateConditionsAreIgnored(t *testing.T) {
	older := conditionalModified.Add(-time.Hour).Format(http.TimeFormat)
	newer := conditionalModified.Add(time.Hour).Format(http.TimeFormat)
	for _, order := range []struct {
		name  string
		dates []string
	}{
		{name: "older first", dates: []string{older, newer}},
		{name: "newer first", dates: []string{newer, older}},
	} {
		for _, dm := range domainMethods(http.MethodGet, http.MethodHead) {
			t.Run(dm.String()+"/"+order.name, func(t *testing.T) {
				req := newDAVRequest(dm.method, dm.domain.member("event"), nil, nil)
				for _, date := range order.dates {
					req.Header.Add("If-Modified-Since", date)
				}
				if rr := serve(newConditionalFixture().h, conditionalOwner, req); rr.Code != http.StatusOK {
					t.Fatalf("%s = %d, want 200", dm.method, rr.Code)
				}
			})
		}
		for _, write := range unmodifiedSinceWrites() {
			t.Run(write.name+"/"+order.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				req := newDAVRequest(write.method, write.target, strings.NewReader(write.body), write.header)
				for _, date := range order.dates {
					req.Header.Add("If-Unmodified-Since", date)
				}
				f.assertOutcome(t, serve(f.h, conditionalOwner, req), write.want, before)
			})
		}
	}
}
