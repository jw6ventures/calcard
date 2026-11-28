package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

// RFC 9110 §8.8.3.2 makes W/ the weak indicator whether or not the client
// quoted the tag after it, and §13.1.2 gives If-None-Match the weak
// comparison, so a PUT carrying If-None-Match: W/<current> never overwrites
// the stored object. §13.1.1 gives If-Match the strong comparison, so
// If-Match: W/<current> never matches it either.
func TestRFC9110_UnquotedWeakEntityTagPut(t *testing.T) {
	for _, d := range conditionalDomains {
		for _, tc := range []struct {
			name   string
			header map[string]string
		}{
			{name: "If-None-Match", header: map[string]string{"If-None-Match": "W/" + conditionalETag}},
			{name: "If-None-Match list", header: map[string]string{"If-None-Match": `"other", W/` + conditionalETag}},
			{name: "If-Match", header: map[string]string{"If-Match": "W/" + conditionalETag}},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(tc.header))
				f.assertRefusedUnchanged(t, rr, http.StatusPreconditionFailed, before)
			})
		}
	}
}

// An If-Match list the server cannot read whole is not satisfied by the
// well-formed members ahead of its garbage: those are only part of the
// condition the client required, so the PUT is refused with 412 and the
// stored object is unchanged.
func TestRFC9110_MalformedIfMatchListPutFailsClosed(t *testing.T) {
	for _, d := range conditionalDomains {
		for _, value := range []string{
			`"` + conditionalETag + `", "unterminated`,
			`*, "unterminated`,
			`"` + conditionalETag + `", "x"y`,
		} {
			t.Run(d.name+"/"+value, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(map[string]string{"If-Match": value}))
				f.assertRefusedUnchanged(t, rr, http.StatusPreconditionFailed, before)
			})
		}
	}
}

// RFC 9110 §13.1.1-§13.1.2 define both conditions as "*" / #entity-tag, so a
// list mixing "*" with an entity-tag is malformed rather than "*": If-Match
// with a stale tag beside "*" must not overwrite whatever is stored, and
// If-None-Match likewise refuses the PUT. "*" alone still matches.
func TestRFC9110_WildcardMixedWithEntityTagPut(t *testing.T) {
	for _, d := range conditionalDomains {
		for _, tc := range []struct {
			name   string
			header map[string]string
		}{
			{name: "If-Match stale and star", header: map[string]string{"If-Match": `"x", *`}},
			{name: "If-Match star and stale", header: map[string]string{"If-Match": `*, "x"`}},
			{name: "If-Match star twice", header: map[string]string{"If-Match": `*, *`}},
			{name: "If-None-Match stale and star", header: map[string]string{"If-None-Match": `"x", *`}},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(tc.header))
				f.assertRefusedUnchanged(t, rr, http.StatusPreconditionFailed, before)
			})
		}
		t.Run(d.name+"/If-Match star alone", func(t *testing.T) {
			f := newConditionalFixture()
			rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(map[string]string{"If-Match": "*"}))
			if rr.Code != http.StatusNoContent && rr.Code != http.StatusOK && rr.Code != http.StatusCreated {
				t.Fatalf("status = %d, want success: %s", rr.Code, rr.Body.String())
			}
		})
	}
	req := httptest.NewRequest(http.MethodPut, "/dav/calendars/5/event.ics", nil)
	req.Header.Add("If-Match", `"x"`)
	req.Header.Add("If-Match", "*")
	if ifMatch := calendarObjectPrecondition(req).IfMatch; ifMatch == nil || ifMatch.Any || len(ifMatch.ETags) != 0 {
		t.Errorf("store If-Match condition of split mixed lines = %+v, want one no stored row satisfies", ifMatch)
	}
}

// The condition the store re-checks inside its write transaction is never
// read up to the garbage of a malformed header either: a malformed If-Match
// is one no stored tag satisfies, and a malformed If-None-Match is "*".
func TestCalendarObjectPreconditionOfMalformedLists(t *testing.T) {
	req := httptest.NewRequest(http.MethodPut, "/dav/calendars/5/event.ics", nil)
	req.Header.Set("If-Match", `"`+conditionalETag+`", *, "unterminated`)
	req.Header.Set("If-None-Match", `"other", "unterminated`)
	precondition := calendarObjectPrecondition(req)
	if ifMatch := precondition.IfMatch; ifMatch == nil || ifMatch.Any || slices.Contains(ifMatch.ETags, conditionalETag) {
		t.Errorf("If-Match condition = %+v, want one no stored tag satisfies", ifMatch)
	}
	if ifNoneMatch := precondition.IfNoneMatch; ifNoneMatch == nil || !ifNoneMatch.Any {
		t.Errorf("If-None-Match condition = %+v, want any stored row to fail it", ifNoneMatch)
	}

	req = httptest.NewRequest(http.MethodPut, "/dav/calendars/5/event.ics", nil)
	req.Header.Set("If-Match", `"other", `+conditionalETag+`, W/"weak"`)
	req.Header.Set("If-None-Match", "W/"+conditionalETag)
	precondition = calendarObjectPrecondition(req)
	if ifMatch := precondition.IfMatch; ifMatch == nil || ifMatch.Any || !slices.Equal(ifMatch.ETags, []string{"other", conditionalETag}) {
		t.Errorf("If-Match condition = %+v, want the strong tags other and %s", ifMatch, conditionalETag)
	}
	if ifNoneMatch := precondition.IfNoneMatch; ifNoneMatch == nil || ifNoneMatch.Any || !slices.Equal(ifNoneMatch.ETags, []string{conditionalETag}) {
		t.Errorf("If-None-Match condition = %+v, want the weak tag %s", ifNoneMatch, conditionalETag)
	}
}
