package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"
)

// malformedIfHeaders are values RFC 4918 §10.4.2's grammar does not admit.
var malformedIfHeaders = []struct{ name, value string }{
	{name: "a tag with no list", value: "<opaquelocktoken:t>"},
	{name: "untagged and tagged lists mixed", value: "(<opaquelocktoken:a>) </dav/calendars/5/x.ics> (<opaquelocktoken:b>)"},
	{name: "an unclosed list", value: "(<opaquelocktoken:a>"},
	{name: "an empty list", value: "()"},
	{name: "Not with nothing to negate", value: "(Not)"},
	{name: "Not twice", value: "(Not Not <opaquelocktoken:a>)"},
	{name: "an unquoted entity tag", value: "([e1])"},
	{name: "an unclosed entity tag", value: `(["e1)`},
	{name: "an empty state token", value: "(<>)"},
	{name: "an unclosed state token", value: "(<opaquelocktoken:a)"},
	{name: "a bare word", value: "(opaquelocktoken:a)"},
	{name: "text after the lists", value: `(["e1"]) extra`},
	{name: "a second tag with no list", value: `</dav/calendars/5/a.ics> (["e1"]) </dav/calendars/5/b.ics>`},
	{name: "a tag holding white space", value: `</dav/calendars/5/a b.ics> (["e1"])`},
}

func TestRFC4918_IfHeaderGrammarRejectsMalformedValues(t *testing.T) {
	for _, tc := range malformedIfHeaders {
		t.Run(tc.name, func(t *testing.T) {
			if state := parseIfHeaderState(tc.value); !state.malformed || len(state.tokens) != 0 {
				t.Fatalf("If: %s parsed as %+v, want malformed and submitting nothing", tc.value, state)
			}
		})
	}
}

// A malformed If header gets 400 and nothing is written.
func TestRFC4918_MalformedIfHeaderIsABadRequest(t *testing.T) {
	for _, tc := range malformedIfHeaders {
		for _, d := range conditionalDomains {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				before := f.state()
				rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(ifHeader(tc.value)))
				f.assertRefusedUnchanged(t, rr, http.StatusBadRequest, before)
			})
		}
	}
}

// A header may carry only so many tagged lists, each naming a resource whose
// state is read to evaluate it.
func TestRFC4918_IfHeaderTaggedListsAreBounded(t *testing.T) {
	var header strings.Builder
	for range maxIfHeaderTaggedLists {
		header.WriteString(`</dav/calendars/5/event.ics> (["e1"]) `)
	}
	if state := parseIfHeaderState(header.String()); state.malformed {
		t.Fatalf("%d tagged lists refused", maxIfHeaderTaggedLists)
	}
	header.WriteString(`</dav/calendars/5/event.ics> (["e1"])`)
	if state := parseIfHeaderState(header.String()); !state.malformed {
		t.Fatalf("%d tagged lists accepted", maxIfHeaderTaggedLists+1)
	}
}

// The grammar's productions parse into the lists and conditions they name,
// each under its tag.
func TestRFC4918_IfHeaderGrammarReadsListsAndConditions(t *testing.T) {
	state := parseIfHeaderState(`</a.ics> (<opaquelocktoken:t> [W/"w"]) (NOT ["s"]) <https://example.com/b.ics> (Not<DAV:no-lock>)`)
	want := []ifListGroup{
		{tag: "/a.ics", lists: [][]ifCondition{
			{{stateToken: "opaquelocktoken:t"}, {entityTag: "w", weak: true}},
			{{negated: true, entityTag: "s"}},
		}},
		{tag: "https://example.com/b.ics", lists: [][]ifCondition{{{negated: true, stateToken: "DAV:no-lock"}}}},
	}
	if state.malformed || len(state.groups) != len(want) {
		t.Fatalf("parsed %+v, want %+v", state, want)
	}
	for i := range want {
		if got := state.groups[i]; got.tag != want[i].tag || !equalConditionLists(got.lists, want[i].lists) {
			t.Fatalf("group %d = %+v, want %+v", i, got, want[i])
		}
	}
	if !state.submitsLockToken("opaquelocktoken:t") || state.submitsLockToken("DAV:no-lock") {
		t.Fatalf("submitted tokens = %q, want only opaquelocktoken:t", state.tokens)
	}
}

func equalConditionLists(got, want [][]ifCondition) bool {
	return slices.EqualFunc(got, want, func(a, b []ifCondition) bool { return slices.Equal(a, b) })
}

// A lock check cannot be decided on an If header that does not parse, so a
// malformed one is 400 on a locked resource too, not 423.
func TestRFC4918_MalformedIfHeaderOnALockedResourceIsABadRequest(t *testing.T) {
	for _, d := range conditionalDomains {
		t.Run(d.name, func(t *testing.T) {
			f := newConditionalFixture(heldLock("opaquelocktoken:held", d.lockPath("event"), "0"))
			before := f.state()
			rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(ifHeader("(<opaquelocktoken:held>")))
			f.assertRefusedUnchanged(t, rr, http.StatusBadRequest, before)
		})
	}
}
