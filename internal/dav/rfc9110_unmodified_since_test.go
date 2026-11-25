package dav

import (
	"net/http"
	"testing"
	"time"
)

// RFC 9110 §13.1.4: a write whose If-Unmodified-Since is earlier than the
// resource's Last-Modified fails with 412 and changes nothing; a later or
// equal date, an invalid one, or one beside If-Match does not stop it.
func TestRFC9110_IfUnmodifiedSinceGuardsWrites(t *testing.T) {
	earlier := conditionalModified.Add(-time.Hour).Format(http.TimeFormat)
	later := conditionalModified.Add(time.Hour).Format(http.TimeFormat)
	for _, tc := range []struct {
		name   string
		header map[string]string
		fails  bool
	}{
		{name: "earlier date", header: map[string]string{"If-Unmodified-Since": earlier}, fails: true},
		{name: "later date", header: map[string]string{"If-Unmodified-Since": later}},
		{name: "date equal to Last-Modified", header: map[string]string{"If-Unmodified-Since": conditionalModified.Format(http.TimeFormat)}},
		{name: "invalid date", header: map[string]string{"If-Unmodified-Since": "not a date"}},
		{name: "earlier date beside a holding If-Match", header: map[string]string{"If-Unmodified-Since": earlier, "If-Match": `"e1"`}},
	} {
		for _, write := range unmodifiedSinceWrites() {
			t.Run(write.name+"/"+tc.name, func(t *testing.T) {
				want := write.want
				if tc.fails {
					want = http.StatusPreconditionFailed
				}
				f := newConditionalFixture()
				before := f.state()
				f.assertOutcome(t, f.serve(write.method, write.target, write.body, write.with(tc.header)), want, before)
			})
		}
	}
}

type unmodifiedSinceWrite struct {
	name, method, target, body string
	header                     map[string]string
	want                       int
}

func unmodifiedSinceWrites() []unmodifiedSinceWrite {
	var writes []unmodifiedSinceWrite
	for _, d := range conditionalDomains {
		destination := map[string]string{"Destination": d.other + "/event" + d.extension}
		writes = append(writes,
			unmodifiedSinceWrite{name: d.name + "/PUT", method: http.MethodPut, target: d.member("event"), body: d.changed(), header: map[string]string{"Content-Type": d.contentType}, want: http.StatusNoContent},
			unmodifiedSinceWrite{name: d.name + "/DELETE", method: http.MethodDelete, target: d.member("event"), want: http.StatusNoContent},
			unmodifiedSinceWrite{name: d.name + "/COPY", method: "COPY", target: d.member("event"), header: destination, want: http.StatusCreated},
			unmodifiedSinceWrite{name: d.name + "/MOVE", method: "MOVE", target: d.member("event"), header: destination, want: http.StatusCreated},
		)
	}
	return writes
}

func (w unmodifiedSinceWrite) with(conditions map[string]string) map[string]string {
	header := map[string]string{}
	for key, value := range w.header {
		header[key] = value
	}
	for key, value := range conditions {
		header[key] = value
	}
	return header
}
