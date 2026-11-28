package httpcond

import (
	"net/http"
	"slices"
	"testing"
	"time"
)

// RFC 9110 §8.8.3 lets an opaque-tag hold ',' and '*', and §13.1.1-§13.1.2
// with the list syntax of §5.6.1 make If-Match and If-None-Match a
// comma-separated list of "*" or entity-tags, so commas inside quotes belong
// to the tag and only a bare "*" member is the any-resource form.
func TestRFC9110_EntityTagList(t *testing.T) {
	for _, tc := range []struct {
		value     string
		any       bool
		malformed bool
		// strong and all are EntityTags under the strong and the weak
		// comparison.
		strong, all []string
	}{
		{value: `"left,*,right"`, strong: []string{"left,*,right"}, all: []string{"left,*,right"}},
		{value: `*`, any: true},
		// "*" / #entity-tag: "*" stands alone or the list is malformed and
		// names nothing (RFC 9110 §13.1.1-§13.1.2).
		{value: `"a", *`, malformed: true},
		{value: `*, "a"`, malformed: true},
		{value: `*, *`, malformed: true},
		{value: ` * ,, `, any: true},
		{value: `W/"a,b"`, all: []string{"a,b"}},
		{value: `W/"a,b", "c"`, strong: []string{"c"}, all: []string{"a,b", "c"}},
		{value: `"*"`, strong: []string{"*"}, all: []string{"*"}},
		{value: `"a" ,, , "b",`, strong: []string{"a", "b"}, all: []string{"a", "b"}},
		{value: "\t\"a\"\t,\"b\"", strong: []string{"a", "b"}, all: []string{"a", "b"}},
		{value: `""`},
		{value: `W/""`},
		// A bare opaque-tag, as the web UI posts it, is a strong tag.
		{value: `abc`, strong: []string{"abc"}, all: []string{"abc"}},
		{value: `abc, "def"`, strong: []string{"abc", "def"}, all: []string{"abc", "def"}},
		{value: `junk, *`, malformed: true},
		// W/ before an unquoted tag makes it weak, as W/ before a quoted
		// one does, so W/abc is never eligible under the strong comparison.
		{value: `W/abc`, all: []string{"abc"}},
		{value: `W/abc, "def"`, strong: []string{"def"}, all: []string{"abc", "def"}},
		{value: `W/*`, all: []string{"*"}},
		// Malformed members end the list: neither they nor anything after
		// them is read, so none of them is "*".
		{value: `*x`, malformed: true},
		{value: `*"a"`, malformed: true},
		{value: `"a`, malformed: true},
		{value: `"a" *`, malformed: true},
		{value: `"x"y, *`, malformed: true},
		{value: `ju"nk", *`, malformed: true},
		{value: `"a b", *`, malformed: true},
		{value: `a b, *`, malformed: true},
		{value: `"ok", "un,*`, malformed: true, strong: []string{"ok"}, all: []string{"ok"}},
		{value: "\"a\x7f\", *", malformed: true},
		{value: `W/`, malformed: true},
		{value: `W/, *`, malformed: true},
		{value: `W/ "a"`, malformed: true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			if got := MatchesAny(tc.value); got != tc.any {
				t.Errorf("MatchesAny(%q) = %t, want %t", tc.value, got, tc.any)
			}
			if got := Malformed(tc.value); got != tc.malformed {
				t.Errorf("Malformed(%q) = %t, want %t", tc.value, got, tc.malformed)
			}
			if got := EntityTags(tc.value, false); !slices.Equal(got, tc.strong) {
				t.Errorf("EntityTags(%q, false) = %q, want %q", tc.value, got, tc.strong)
			}
			if got := EntityTags(tc.value, true); !slices.Equal(got, tc.all) {
				t.Errorf("EntityTags(%q, true) = %q, want %q", tc.value, got, tc.all)
			}
		})
	}
}

// A malformed If-None-Match cannot be read past its garbage, where a "*" may
// sit, so it fails every state-changing request, on an existing resource or
// an absent one, and GET and HEAD ignore it rather than answer 304. A
// malformed If-Match fails every request, even when a well-formed tag ahead
// of the garbage matches, since that tag is only part of the condition.
func TestRFC9110_MalformedConditionFailsClosed(t *testing.T) {
	const garbage = `"junk"x, *`
	modified := time.Date(2026, 11, 7, 10, 0, 0, 0, time.UTC)
	existing := Validators{Exists: true, ETag: "e1", LastModified: modified}
	for _, tc := range []struct {
		name     string
		method   string
		header   map[string]string
		resource Validators
		want     Result
	}{
		{name: "If-None-Match PUT existing", method: http.MethodPut, header: map[string]string{"If-None-Match": garbage}, resource: existing, want: PreconditionFailed},
		{name: "If-None-Match PUT absent", method: http.MethodPut, header: map[string]string{"If-None-Match": garbage}, want: PreconditionFailed},
		{name: "If-None-Match DELETE existing", method: http.MethodDelete, header: map[string]string{"If-None-Match": garbage}, resource: existing, want: PreconditionFailed},
		{name: "If-None-Match PUT with a non-matching tag ahead", method: http.MethodPut, header: map[string]string{"If-None-Match": `"other", ` + garbage}, resource: existing, want: PreconditionFailed},
		{name: "If-None-Match GET existing", method: http.MethodGet, header: map[string]string{"If-None-Match": garbage}, resource: existing, want: Proceed},
		{name: "If-None-Match HEAD existing", method: http.MethodHead, header: map[string]string{"If-None-Match": `"e1"x`}, resource: existing, want: Proceed},
		{name: "If-None-Match GET falls back to If-Modified-Since", method: http.MethodGet, header: map[string]string{"If-None-Match": garbage, "If-Modified-Since": modified.Format(http.TimeFormat)}, resource: existing, want: NotModified},
		{name: "If-Match PUT existing", method: http.MethodPut, header: map[string]string{"If-Match": garbage}, resource: existing, want: PreconditionFailed},
		{name: "If-Match GET existing", method: http.MethodGet, header: map[string]string{"If-Match": garbage}, resource: existing, want: PreconditionFailed},
		{name: "If-Match PUT with current tag ahead", method: http.MethodPut, header: map[string]string{"If-Match": `"e1", ` + garbage}, resource: existing, want: PreconditionFailed},
		{name: "If-Match PUT with current tag ahead of an unterminated tag", method: http.MethodPut, header: map[string]string{"If-Match": `"e1", "unterminated`}, resource: existing, want: PreconditionFailed},
		{name: "If-Match PUT with star ahead of an unterminated tag", method: http.MethodPut, header: map[string]string{"If-Match": `*, "unterminated`}, resource: existing, want: PreconditionFailed},
		{name: "If-Match GET with current tag ahead", method: http.MethodGet, header: map[string]string{"If-Match": `"e1", "unterminated`}, resource: existing, want: PreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			for key, value := range tc.header {
				header.Set(key, value)
			}
			if got := Evaluate(header, tc.method, tc.resource); got != tc.want {
				t.Fatalf("Evaluate(%s %v, %+v) = %v, want %v", tc.method, tc.header, tc.resource, got, tc.want)
			}
			if tc.method == http.MethodGet || tc.method == http.MethodHead {
				return
			}
			if got, want := Check(header.Get("If-Match"), header.Get("If-None-Match"), tc.resource.ETag, tc.resource.Exists), tc.want == Proceed; got != want {
				t.Fatalf("Check(%v, %+v) = %t, want %t", tc.header, tc.resource, got, want)
			}
		})
	}
}

// A quoted tag holding "*" between commas names only itself, so it neither
// satisfies If-Match on another resource nor fails If-None-Match on one.
func TestRFC9110_QuotedCommaTagIsNotAWildcard(t *testing.T) {
	const tag = `"left,*,right"`
	if Check(tag, "", "e1", true) {
		t.Errorf("Check(If-Match=%s) on e1 = true, want false", tag)
	}
	if !Check(tag, "", "left,*,right", true) {
		t.Errorf("Check(If-Match=%s) on left,*,right = false, want true", tag)
	}
	if !Check("", tag, "e1", true) {
		t.Errorf("Check(If-None-Match=%s) on e1 = false, want true", tag)
	}
	if Check("", tag, "left,*,right", true) {
		t.Errorf("Check(If-None-Match=%s) on left,*,right = true, want false", tag)
	}
	if Check(`"x"y, *`, "", "e1", true) {
		t.Error(`Check(If-Match="x"y, *) on e1 = true, want malformed list to fail`)
	}
	if Check(`"e1", "x"y`, "", "e1", true) {
		t.Error(`Check(If-Match="e1", "x"y) on e1 = true, want malformed list to fail`)
	}
	if Check(`W/"e1"`, "", "e1", true) || Check("", `W/"e1"`, "e1", true) {
		t.Error(`W/"e1" must match e1 only under the weak comparison`)
	}
	if !Check("", `""`, "", true) {
		t.Error(`"" matches a resource without an entity tag`)
	}
}

// RFC 9110 §8.8.3.2: W/ marks a weak tag whether or not the client quoted
// it, and If-None-Match uses the weak comparison (§13.1.2), so W/e1 matches
// the stored e1 and a write carrying it never overwrites that resource, while
// If-Match uses the strong comparison (§13.1.1) and never matches W/e1. An
// unquoted tag without W/ is strong, as the web UI posts it.
func TestRFC9110_UnquotedWeakEntityTag(t *testing.T) {
	existing := Validators{Exists: true, ETag: "e1"}
	for _, tc := range []struct {
		name   string
		method string
		field  string
		value  string
		want   Result
	}{
		{name: "If-None-Match PUT", method: http.MethodPut, field: "If-None-Match", value: `W/e1`, want: PreconditionFailed},
		{name: "If-None-Match PUT in a list", method: http.MethodPut, field: "If-None-Match", value: `"other", W/e1`, want: PreconditionFailed},
		{name: "If-None-Match PUT other tag", method: http.MethodPut, field: "If-None-Match", value: `W/other`, want: Proceed},
		{name: "If-None-Match GET", method: http.MethodGet, field: "If-None-Match", value: `W/e1`, want: NotModified},
		{name: "If-Match PUT", method: http.MethodPut, field: "If-Match", value: `W/e1`, want: PreconditionFailed},
		{name: "If-Match PUT unquoted strong", method: http.MethodPut, field: "If-Match", value: `e1`, want: Proceed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			header.Set(tc.field, tc.value)
			if got := Evaluate(header, tc.method, existing); got != tc.want {
				t.Fatalf("Evaluate(%s %s: %s) = %v, want %v", tc.method, tc.field, tc.value, got, tc.want)
			}
			if tc.method != http.MethodPut {
				return
			}
			if got, want := Check(header.Get("If-Match"), header.Get("If-None-Match"), existing.ETag, true), tc.want == Proceed; got != want {
				t.Fatalf("Check(%s: %s) = %t, want %t", tc.field, tc.value, got, want)
			}
		})
	}
}

// RFC 9110 §5.3: field lines combine into one list, and a quoted tag on one
// line stays whole while "*" on another is still the any-resource form.
func TestRFC9110_EntityTagListAcrossFieldLines(t *testing.T) {
	current := Validators{Exists: true, ETag: "e1"}
	for _, tc := range []struct {
		name  string
		field string
		lines []string
		want  Result
	}{
		{name: "If-Match quoted star tag alone", field: "If-Match", lines: []string{`"x,*,y"`}, want: PreconditionFailed},
		{name: "If-Match quoted star tag then current", field: "If-Match", lines: []string{`"x,*,y"`, `"e1"`}, want: Proceed},
		{name: "If-Match quoted star tag then star", field: "If-Match", lines: []string{`W/"x,*,y"`, `*`}, want: PreconditionFailed},
		{name: "If-None-Match quoted star tag alone", field: "If-None-Match", lines: []string{`"x,*,y"`, `W/"a,b"`}, want: Proceed},
		{name: "If-None-Match weak comma tag", field: "If-None-Match", lines: []string{`"x,*,y"`, `W/"e1"`}, want: PreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			for _, line := range tc.lines {
				header.Add(tc.field, line)
			}
			if got := Evaluate(header, http.MethodPut, current); got != tc.want {
				t.Fatalf("Evaluate(%s: %q) = %v, want %v", tc.field, tc.lines, got, tc.want)
			}
		})
	}
}
