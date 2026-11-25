package httpcond

import (
	"net/http"
	"testing"
)

// RFC 9110 §5.2-§5.3: repeated field lines of a list-based field are one
// comma-separated list, so a request may split If-Match or If-None-Match
// across lines, and "*" may arrive on a line of its own.
func TestRFC9110_SplitConditionalFieldLines(t *testing.T) {
	current := Validators{Exists: true, ETag: "e1"}
	for _, tc := range []struct {
		name   string
		field  string
		lines  []string
		method string
		want   Result
	}{
		{name: "If-None-Match current on second line, GET", field: "If-None-Match", lines: []string{`"old"`, `"e1"`}, method: http.MethodGet, want: NotModified},
		{name: "If-None-Match current on second line, PUT", field: "If-None-Match", lines: []string{`"old"`, `"e1"`}, method: http.MethodPut, want: PreconditionFailed},
		{name: "If-None-Match star on second line", field: "If-None-Match", lines: []string{`"old"`, "*"}, method: http.MethodPut, want: PreconditionFailed},
		{name: "If-None-Match none current", field: "If-None-Match", lines: []string{`"old"`, `"older"`}, method: http.MethodGet, want: Proceed},
		{name: "If-Match current on second line", field: "If-Match", lines: []string{`"old"`, `"e1"`}, method: http.MethodPut, want: Proceed},
		{name: "If-Match star on second line", field: "If-Match", lines: []string{`"old"`, "*"}, method: http.MethodPut, want: Proceed},
		{name: "If-Match none current", field: "If-Match", lines: []string{`"old"`, `"older"`}, method: http.MethodPut, want: PreconditionFailed},
		{name: "empty first line", field: "If-Match", lines: []string{"", `"old"`}, method: http.MethodPut, want: PreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			for _, line := range tc.lines {
				header.Add(tc.field, line)
			}
			if !Present(header) {
				t.Fatal("Present = false")
			}
			if got := Evaluate(header, tc.method, current); got != tc.want {
				t.Fatalf("Evaluate = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestListFieldJoinsLines(t *testing.T) {
	header := http.Header{}
	header.Add("If-Match", ` "a" `)
	header.Add("If-Match", "")
	header.Add("If-Match", `"b", "c"`)
	if got, want := ListField(header, "If-Match"), `"a", "b", "c"`; got != want {
		t.Fatalf("ListField = %q, want %q", got, want)
	}
	if got := ListField(header, "If-None-Match"); got != "" {
		t.Fatalf("absent field = %q, want empty", got)
	}
	if EntityTags(`"a", *`, false)[0] != "a" || len(EntityTags(`"a", *`, false)) != 1 || !MatchesAny(`"a", *`) {
		t.Fatal(`"*" in a combined list is not the any-match form`)
	}
}
