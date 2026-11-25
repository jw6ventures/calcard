package dav

// Strict multistatus checks that tests opt into.
//
// parseMultistatus validates the RFC 4918 §14 content models, which fix what a
// DAV:response may contain but not what the response set as a whole may say.
// The checks here cover the cross-element rules a conforming multistatus must
// also meet and that the content models cannot express:
//
//   - every DAV:href is a URI reference under RFC 3986 (RFC 4918 §14.7);
//   - no URL is the subject of more than one DAV:response (RFC 4918 §13, which
//     RFC 6578 §6.4 carries into sync-collection);
//   - every requested property is reported exactly once per DAV:response that
//     carries propstats, under whatever status applies (RFC 4918 §9.1);
//   - no DAV:response mixes a bare DAV:status with DAV:propstat (RFC 4918
//     §14.24);
//   - every DAV:href naming a response uses one format, all absolute paths
//     or all full URIs (RFC 4918 §8.3).
//
// The checks run over the raw element tree from parseRootElement rather than
// over parseMultistatus's typed result, so they can be called from inside
// parseMultistatus and still report a document the content-model check would
// refuse before the rest could be examined.

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
)

// assertStrictMultistatus fails the test for every way body breaks the checks
// above. requested names the properties the request asked for by name; pass nil
// for allprop, propname and the REPORTs that return no per-property statuses,
// which skips the once-per-response property check.
func assertStrictMultistatus(t *testing.T, body []byte, requested []xml.Name) {
	t.Helper()
	violations := strictMultistatusViolations(body, requested)
	for _, violation := range violations {
		t.Errorf("strict multistatus: %s", violation)
	}
	if len(violations) > 0 {
		t.Logf("multistatus body: %s", body)
	}
}

// strictMultistatusViolations returns one message per breach, in document
// order, or nil when body passes. A body that is not a DAV:multistatus at all
// is a single violation.
func strictMultistatusViolations(body []byte, requested []xml.Name) []string {
	root, err := parseRootElement(body, davQN("multistatus"))
	if err != nil {
		return []string{fmt.Sprintf("not a DAV:multistatus document: %v", err)}
	}

	var violations []string
	seenHrefs := make(map[string]int)
	for i, response := range root.childrenNamed(davQN("response")) {
		label := fmt.Sprintf("response #%d", i+1)
		violations = append(violations, hrefViolations(label, response, seenHrefs, i)...)
		violations = append(violations, statusAlternationViolations(label, response)...)
		violations = append(violations, requestedPropertyViolations(label, response, requested)...)
	}
	return append(violations, hrefFormViolations(root)...)
}

// hrefViolations checks every DAV:href of one response for URI-reference syntax
// and for reuse by an earlier response. seen maps a canonical href to the index
// of the response that first named it.
func hrefViolations(label string, response davElement, seen map[string]int, index int) []string {
	var violations []string
	named := make(map[string]struct{})
	for _, href := range response.childrenNamed(davQN("href")) {
		if err := checkURIReference(href.Text); err != nil {
			violations = append(violations, fmt.Sprintf("%s: DAV:href %q is not a URI reference: %v", label, href.Text, err))
			continue
		}
		canonical := canonicalHref(href.Text)
		if _, again := named[canonical]; again {
			continue
		}
		named[canonical] = struct{}{}
		if first, dup := seen[canonical]; dup {
			violations = append(violations, fmt.Sprintf("%s: DAV:href %q already answered by response #%d; RFC 4918 §13 allows one DAV:response per URL",
				label, href.Text, first+1))
			continue
		}
		seen[canonical] = index
	}
	return violations
}

// statusAlternationViolations rejects a response that carries both a bare
// DAV:status and DAV:propstat elements.
func statusAlternationViolations(label string, response davElement) []string {
	propstats := len(response.childrenNamed(davQN("propstat")))
	statuses := len(response.childrenNamed(davQN("status")))
	if propstats > 0 && statuses > 0 {
		return []string{fmt.Sprintf("%s: carries %d DAV:propstat and a bare DAV:status; RFC 4918 §14.24 admits one or the other", label, propstats)}
	}
	return nil
}

// requestedPropertyViolations requires each requested property to appear in
// exactly one DAV:prop among the response's propstats. A response with no
// propstats answers the whole resource with a status and reports no
// properties, so it is exempt.
func requestedPropertyViolations(label string, response davElement, requested []xml.Name) []string {
	propstats := response.childrenNamed(davQN("propstat"))
	if len(propstats) == 0 {
		return nil
	}
	reported := make(map[xml.Name]int)
	for _, propstat := range propstats {
		for _, prop := range propstat.childrenNamed(davQN("prop")) {
			for _, property := range prop.Children {
				reported[property.Name]++
			}
		}
	}

	var violations []string
	for _, name := range requested {
		switch n := reported[name]; {
		case n == 0:
			violations = append(violations, fmt.Sprintf("%s: requested property %s is reported in no DAV:propstat; RFC 4918 §9.1 reports every requested property",
				label, qnString(name)))
		case n > 1:
			violations = append(violations, fmt.Sprintf("%s: requested property %s is reported %d times; RFC 4918 §9.1 reports it once",
				label, qnString(name), n))
		}
	}
	return violations
}

// childrenNamed returns the direct children of e with the given name.
func (e davElement) childrenNamed(name xml.Name) []davElement {
	var out []davElement
	for _, child := range e.Children {
		if child.Name == name {
			out = append(out, child)
		}
	}
	return out
}

// checkURIReference reports why s is not a URI-reference under RFC 3986 §4.1.
// A URI reference is built only from the unreserved, reserved and percent-
// encoded octets of §2, so a space, a control character, a non-ASCII byte, one
// of the delimiters §2.2 leaves out, or a '%' not followed by two hex digits
// fails. An empty reference is syntactically valid but names no resource, so it
// fails here too.
func checkURIReference(s string) error {
	if s == "" {
		return errors.New("empty")
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '%':
			if i+2 >= len(s) {
				return fmt.Errorf("'%%' at offset %d is not followed by two hex digits", i)
			}
			if _, ok := unhexDigit(s[i+1]); !ok {
				return fmt.Errorf("'%%' at offset %d is not followed by two hex digits", i)
			}
			if _, ok := unhexDigit(s[i+2]); !ok {
				return fmt.Errorf("'%%' at offset %d is not followed by two hex digits", i)
			}
			i += 2
		case isUnreservedURIChar(c), strings.IndexByte(uriReservedChars, c) >= 0:
		default:
			return fmt.Errorf("byte %#02x at offset %d is not permitted in a URI reference", c, i)
		}
	}
	if _, err := url.Parse(s); err != nil {
		return err
	}
	return nil
}

// uriReservedChars is the RFC 3986 §2.2 reserved set: gen-delims and
// sub-delims.
const uriReservedChars = ":/?#[]@!$&'()*+,;="

func strictTestMultistatus(responses ...string) []byte {
	return []byte(`<?xml version="1.0" encoding="utf-8"?>` +
		`<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
		strings.Join(responses, "") + `</D:multistatus>`)
}

func strictTestPropResponse(href string, propstats ...string) string {
	return "<D:response><D:href>" + href + "</D:href>" + strings.Join(propstats, "") + "</D:response>"
}

func strictTestPropstat(status string, props ...string) string {
	return "<D:propstat><D:prop>" + strings.Join(props, "") + "</D:prop><D:status>HTTP/1.1 " + status + "</D:status></D:propstat>"
}

func TestStrictMultistatusAcceptsConformingBodies(t *testing.T) {
	displayName := davQN("displayname")
	etag := davQN("getetag")

	tests := []struct {
		name      string
		body      []byte
		requested []xml.Name
	}{
		{
			name: "split across 200 and 404 propstats",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/",
				strictTestPropstat("200 OK", "<D:displayname>Work</D:displayname>"),
				strictTestPropstat("404 Not Found", "<D:getetag/>"))),
			requested: []xml.Name{displayName, etag},
		},
		{
			name: "forbidden status for a requested property",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/",
				strictTestPropstat("403 Forbidden", "<D:displayname/>"))),
			requested: []xml.Name{displayName},
		},
		{
			name: "bare status response has no propstats to check",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/a.ics", strictTestPropstat("200 OK", "<D:getetag>\"1\"</D:getetag>")),
				"<D:response><D:href>/dav/calendars/1/gone.ics</D:href><D:status>HTTP/1.1 404 Not Found</D:status></D:response>"),
			requested: []xml.Name{etag},
		},
		{
			name: "unknown requested set skips the property check",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/",
				strictTestPropstat("200 OK", "<D:displayname>Work</D:displayname>"))),
		},
		{
			name: "percent escapes and non-ASCII spelled as escapes",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/a%20b.ics", strictTestPropstat("200 OK", "<D:getetag/>")),
				strictTestPropResponse("/dav/calendars/1/caf%C3%A9.ics", strictTestPropstat("200 OK", "<D:getetag/>"))),
			requested: []xml.Name{etag},
		},
		{
			name: "absolute and mailto references",
			body: strictTestMultistatus(
				strictTestPropResponse("http://cal.example.com/bernard/work/abcd1.ics", strictTestPropstat("200 OK", "<D:getetag/>")),
				strictTestPropResponse("mailto:bernard@example.com", strictTestPropstat("200 OK", "<D:getetag/>"))),
			requested: []xml.Name{etag},
		},
		{
			name: "empty multistatus",
			body: strictTestMultistatus(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if violations := strictMultistatusViolations(tt.body, tt.requested); len(violations) != 0 {
				t.Fatalf("violations = %q, want none; body: %s", violations, tt.body)
			}
			assertStrictMultistatus(t, tt.body, tt.requested)
		})
	}
}

func TestStrictMultistatusReportsEachBreach(t *testing.T) {
	displayName := davQN("displayname")
	etag := davQN("getetag")
	okEtag := strictTestPropstat("200 OK", "<D:getetag/>")

	tests := []struct {
		name      string
		body      []byte
		requested []xml.Name
		want      []string
	}{
		{
			name: "unescaped space in href",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/a b.ics", okEtag)),
			want: []string{`DAV:href "/dav/calendars/1/a b.ics" is not a URI reference`},
		},
		{
			name: "bare percent in href",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/100%.ics", okEtag)),
			want: []string{`is not a URI reference: '%' at offset 20 is not followed by two hex digits`},
		},
		{
			name: "percent followed by one hex digit and a non-hex",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/a%4g.ics", okEtag)),
			want: []string{`is not a URI reference`},
		},
		{
			name: "raw non-ASCII in href",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/café.ics", okEtag)),
			want: []string{`is not a URI reference`},
		},
		{
			name: "angle bracket and quote in href",
			body: strictTestMultistatus(strictTestPropResponse(`/dav/calendars/1/&lt;a&gt;&quot;.ics`, okEtag)),
			want: []string{`is not a URI reference`},
		},
		{
			name: "empty href",
			body: strictTestMultistatus(strictTestPropResponse("", okEtag)),
			want: []string{`DAV:href "" is not a URI reference: empty`},
		},
		{
			name: "same href in two responses",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/a.ics", okEtag),
				strictTestPropResponse("/dav/calendars/1/a.ics", okEtag)),
			want: []string{`response #2: DAV:href "/dav/calendars/1/a.ics" already answered by response #1`},
		},
		{
			name: "same href differing only in escape case and unreserved escapes",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/caf%c3%a9~.ics", okEtag),
				strictTestPropResponse("/dav/calendars/1/caf%C3%A9%7E.ics", okEtag)),
			want: []string{`already answered by response #1`},
		},
		{
			name: "same href in a status-only response and a propstat response",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/a.ics", okEtag),
				"<D:response><D:href>/dav/calendars/1/a.ics</D:href><D:status>HTTP/1.1 404 Not Found</D:status></D:response>"),
			want: []string{`already answered by response #1`},
		},
		{
			name:      "requested property in no propstat",
			body:      strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/", okEtag)),
			requested: []xml.Name{etag, displayName},
			want:      []string{`requested property {DAV:}displayname is reported in no DAV:propstat`},
		},
		{
			name: "requested property in two propstats",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/",
				strictTestPropstat("200 OK", "<D:getetag/>"),
				strictTestPropstat("404 Not Found", "<D:getetag/>"))),
			requested: []xml.Name{etag},
			want:      []string{`requested property {DAV:}getetag is reported 2 times`},
		},
		{
			name: "requested property twice in one prop",
			body: strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/",
				strictTestPropstat("200 OK", "<D:getetag/><D:getetag/>"))),
			requested: []xml.Name{etag},
			want:      []string{`requested property {DAV:}getetag is reported 2 times`},
		},
		{
			name: "property check applies to every response",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/a.ics", okEtag),
				strictTestPropResponse("/dav/calendars/1/b.ics", strictTestPropstat("200 OK", "<D:displayname/>"))),
			requested: []xml.Name{etag},
			want:      []string{`response #2: requested property {DAV:}getetag is reported in no DAV:propstat`},
		},
		{
			name: "propstat mixed with a bare status",
			body: strictTestMultistatus("<D:response><D:href>/dav/calendars/1/a.ics</D:href>" + okEtag +
				"<D:status>HTTP/1.1 200 OK</D:status></D:response>"),
			want: []string{`carries 1 DAV:propstat and a bare DAV:status`},
		},
		{
			name: "several breaches are all reported",
			body: strictTestMultistatus(
				strictTestPropResponse("/dav/calendars/1/a b.ics", okEtag),
				strictTestPropResponse("/dav/calendars/1/a b.ics", okEtag)),
			requested: []xml.Name{displayName},
			want: []string{
				`response #1: DAV:href "/dav/calendars/1/a b.ics" is not a URI reference`,
				`response #1: requested property {DAV:}displayname is reported in no DAV:propstat`,
				`response #2: DAV:href "/dav/calendars/1/a b.ics" is not a URI reference`,
				`response #2: requested property {DAV:}displayname is reported in no DAV:propstat`,
			},
		},
		{
			name: "not a multistatus",
			body: []byte(`<D:error xmlns:D="DAV:"/>`),
			want: []string{`not a DAV:multistatus document`},
		},
		{
			name: "not XML",
			body: []byte(`<D:multistatus`),
			want: []string{`not a DAV:multistatus document`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := strictMultistatusViolations(tt.body, tt.requested)
			if len(violations) != len(tt.want) {
				t.Fatalf("violations = %q, want %d matching %q", violations, len(tt.want), tt.want)
			}
			for i, want := range tt.want {
				if !strings.Contains(violations[i], want) {
					t.Errorf("violation %d = %q, want it to contain %q", i, violations[i], want)
				}
			}
		})
	}
}

func TestCheckURIReference(t *testing.T) {
	valid := []string{
		"/dav/calendars/1/",
		"/dav/calendars/1/a%20b.ics",
		"/dav/calendars/1/%e2%82%ac.ics",
		"a.ics",
		"../a.ics",
		"?query=1&x=y#frag",
		"http://cal.example.com:8080/a;b=c,d",
		"mailto:bernard@example.com",
		"/a/(b)/*'!$+.ics",
	}
	for _, s := range valid {
		if err := checkURIReference(s); err != nil {
			t.Errorf("checkURIReference(%q) = %v, want nil", s, err)
		}
	}

	invalid := []string{
		"",
		"/a b",
		"/a\tb",
		"/a\nb",
		"/a%",
		"/a%4",
		"/a%zz",
		"/a%4z",
		"/€.ics",
		`/a"b`,
		"/a<b>",
		`/a\b`,
		"/a^b",
		"/a`b",
		"/a{b}",
		"/a|b",
	}
	for _, s := range invalid {
		if err := checkURIReference(s); err == nil {
			t.Errorf("checkURIReference(%q) = nil, want an error", s)
		}
	}
}
