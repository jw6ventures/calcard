package dav

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

type davMultistatus struct {
	SyncToken string
	Responses []davResponse
}

// davResponse holds Hrefs as a slice so tests can assert cardinality: RFC 4918
// §14.24 permits multiple hrefs only in a response carrying a bare status.
type davResponse struct {
	Hrefs     []string
	Propstats []davPropstat
	Status    string
	Error     *davError
}

type davPropstat struct {
	Prop   davPropBag
	Status string
	Error  *davError
}

// davPropBag captures every child of DAV:prop whatever its namespace.
type davPropBag struct {
	Props []davElement
}

type davError struct {
	XMLName    xml.Name
	Conditions []davElement
}

// parseMultistatus decodes a DAV:multistatus body and validates the RFC 4918
// §14.16 content model, plus RFC 6578 §6.4's DAV:sync-token addition.
func parseMultistatus(data []byte) (davMultistatus, error) {
	root, err := parseRootElement(data, davQN("multistatus"))
	if err != nil {
		return davMultistatus{}, err
	}
	if err := checkChildModel(root,
		bound(davQN("response"), 0, unbounded),
		bound(davQN("responsedescription"), 0, 1),
		bound(davQN("sync-token"), 0, 1),
	); err != nil {
		return davMultistatus{}, err
	}
	var ms davMultistatus
	for _, child := range root.Children {
		switch child.Name {
		case davQN("response"):
			resp, err := parseResponse(child)
			if err != nil {
				return davMultistatus{}, err
			}
			ms.Responses = append(ms.Responses, resp)
		case davQN("sync-token"):
			text, err := scalarText(child)
			if err != nil {
				return davMultistatus{}, err
			}
			ms.SyncToken = strings.TrimSpace(text)
		}
	}
	return ms, nil
}

// parseResponse validates the RFC 4918 §14.24 content model of a DAV:response
// and retypes it:
//
//	<!ELEMENT response (href, ((href*, status)|(propstat+)), error?,
//	                    responsedescription?, location?) >
//
// The alternation is the substantive half: a response answers with per-property
// statuses or with one bare status for the whole resource, never both, and only
// the bare-status form may name several hrefs. Whether a DAV:status is present
// is tracked apart from what it says, because an empty <DAV:status/> is present
// for the purposes of that alternation however little it carries.
func parseResponse(el davElement) (davResponse, error) {
	if err := checkChildModel(el,
		bound(davQN("href"), 1, unbounded),
		bound(davQN("propstat"), 0, unbounded),
		bound(davQN("status"), 0, 1),
		bound(davQN("error"), 0, 1),
		bound(davQN("responsedescription"), 0, 1),
		bound(davQN("location"), 0, 1),
	); err != nil {
		return davResponse{}, err
	}

	var (
		resp      davResponse
		hasStatus bool
	)
	for _, child := range el.Children {
		switch child.Name {
		case davQN("href"):
			href, err := hrefText(child)
			if err != nil {
				return davResponse{}, err
			}
			resp.Hrefs = append(resp.Hrefs, href)
		case davQN("propstat"):
			ps, err := parsePropstat(child)
			if err != nil {
				return davResponse{}, err
			}
			resp.Propstats = append(resp.Propstats, ps)
		case davQN("status"):
			text, err := scalarText(child)
			if err != nil {
				return davResponse{}, err
			}
			resp.Status, hasStatus = text, true
		case davQN("error"):
			resp.Error = &davError{XMLName: child.Name, Conditions: child.Children}
		}
	}

	switch {
	case len(resp.Propstats) > 0 && hasStatus:
		return davResponse{}, fmt.Errorf("DAV:response carries both %d DAV:propstat elements and a bare DAV:status %q, which RFC 4918 §14.24 does not admit",
			len(resp.Propstats), resp.Status)
	case len(resp.Propstats) == 0 && !hasStatus:
		return davResponse{}, errors.New("DAV:response carries neither a DAV:propstat nor a DAV:status")
	case len(resp.Hrefs) > 1 && len(resp.Propstats) > 0:
		return davResponse{}, fmt.Errorf("DAV:response carries %d DAV:href elements alongside DAV:propstat; RFC 4918 §14.24 admits several hrefs only with a bare DAV:status", len(resp.Hrefs))
	}
	if hasStatus {
		if _, err := parseStatusLine(resp.Status); err != nil {
			return davResponse{}, err
		}
	}
	return resp, nil
}

// parsePropstat validates the RFC 4918 §14.22 content model of a DAV:propstat:
//
//	<!ELEMENT propstat (prop, status, error?, responsedescription?) >
func parsePropstat(el davElement) (davPropstat, error) {
	if err := checkChildModel(el,
		bound(davQN("prop"), 1, 1),
		bound(davQN("status"), 1, 1),
		bound(davQN("error"), 0, 1),
		bound(davQN("responsedescription"), 0, 1),
	); err != nil {
		return davPropstat{}, err
	}

	var ps davPropstat
	for _, child := range el.Children {
		switch child.Name {
		case davQN("prop"):
			ps.Prop.Props = child.Children
		case davQN("status"):
			text, err := scalarText(child)
			if err != nil {
				return davPropstat{}, err
			}
			ps.Status = text
		case davQN("error"):
			ps.Error = &davError{XMLName: child.Name, Conditions: child.Children}
		}
	}
	if _, err := parseStatusLine(ps.Status); err != nil {
		return davPropstat{}, err
	}
	return ps, nil
}

// decodeMultistatus decodes a 207 body, failing the test unless the status is
// 207 Multi-Status and the body is a DAV:multistatus conforming to the RFC 4918
// content models.
func decodeMultistatus(t *testing.T, rr *httptest.ResponseRecorder) davMultistatus {
	t.Helper()
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("status = %d, want 207 Multi-Status; body: %s", rr.Code, rr.Body.String())
	}
	ms, err := parseMultistatus(rr.Body.Bytes())
	if err != nil {
		t.Fatalf("decode multistatus: %v; body: %s", err, rr.Body.String())
	}
	return ms
}

// hrefText returns the URI a DAV:href carries. RFC 4918 §14.7 makes the
// element's content the URI itself, so surrounding whitespace is not
// insignificant markup to trim away: it is a malformed href, and trimming it
// would let one satisfy an assertion advertised as exact.
func hrefText(el davElement) (string, error) {
	text, err := scalarText(el)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(text) != text {
		return "", fmt.Errorf("%s content %q is padded with whitespace; RFC 4918 §14.7 makes the element content the URI itself",
			qnString(el.Name), text)
	}
	return text, nil
}

// canonicalHref normalizes a DAV href for comparison, applying RFC 3986 §6.2.2
// syntax-based normalization and nothing beyond it:
//
//   - scheme and authority are case-normalized (§6.2.2.1) but kept whole, so an
//     href naming a foreign host never matches a path-absolute expectation and
//     one carrying userinfo never matches the same URI without it;
//   - percent-escapes are decoded only for unreserved characters (§6.2.2.2), so
//     "%2F" stays distinct from "/";
//   - the path is otherwise compared verbatim. Dot segments and empty segments
//     are deliberately *not* removed: CalCard emits neither, so an href
//     carrying one is a serialization regression rather than something to
//     normalize into agreement.
//
// Any query or fragment is kept for the same reason, as is the opaque part of a
// non-hierarchical URI such as the mailto: form RFC 6638 §2.4.1 uses for a
// calendar user address. The trailing slash is preserved because it is what
// distinguishes a collection href from a calendar object resource href.
//
// Whitespace is not trimmed. hrefText rejects a padded href outright, so
// folding one into agreement here would only hide it from the href assertions.
func canonicalHref(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	var out strings.Builder
	if u.Scheme != "" {
		out.WriteString(strings.ToLower(u.Scheme))
		out.WriteString(":")
	}
	if u.Opaque != "" {
		out.WriteString(normalizePercentEncoding(u.Opaque))
	}
	if u.Host != "" || u.User != nil {
		out.WriteString("//")
		if u.User != nil {
			out.WriteString(u.User.String())
			out.WriteString("@")
		}
		out.WriteString(strings.ToLower(u.Host))
	}
	out.WriteString(normalizePercentEncoding(u.EscapedPath()))
	if u.ForceQuery || u.RawQuery != "" {
		out.WriteString("?")
		out.WriteString(u.RawQuery)
	}
	if u.Fragment != "" {
		out.WriteString("#")
		out.WriteString(u.EscapedFragment())
	}
	return out.String()
}

// normalizePercentEncoding implements RFC 3986 §6.2.2.2: an escape naming an
// unreserved character is decoded, and every other escape keeps its percent
// form with upper-cased hex digits. Reserved characters therefore stay escaped,
// which is what keeps "/a%2Fb.ics" from comparing equal to "/a/b.ics".
func normalizePercentEncoding(escaped string) string {
	var out strings.Builder
	for i := 0; i < len(escaped); i++ {
		c := escaped[i]
		if c != '%' || i+2 >= len(escaped) {
			out.WriteByte(c)
			continue
		}
		hi, hiOK := unhexDigit(escaped[i+1])
		lo, loOK := unhexDigit(escaped[i+2])
		if !hiOK || !loOK {
			out.WriteByte(c)
			continue
		}
		if decoded := hi<<4 | lo; isUnreservedURIChar(decoded) {
			out.WriteByte(decoded)
		} else {
			out.WriteString("%")
			out.WriteString(strings.ToUpper(escaped[i+1 : i+3]))
		}
		i += 2
	}
	return out.String()
}

func unhexDigit(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// isUnreservedURIChar reports the RFC 3986 §2.3 unreserved set.
func isUnreservedURIChar(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	case c == '-', c == '.', c == '_', c == '~':
		return true
	}
	return false
}

func (ms davMultistatus) hrefs() []string {
	out := make([]string, 0, len(ms.Responses))
	for _, resp := range ms.Responses {
		for _, href := range resp.Hrefs {
			out = append(out, canonicalHref(href))
		}
	}
	return out
}

// responseForHref returns the single DAV:response for want. RFC 4918 §13 allows
// exactly one response per URL, so zero or several matches both fail.
func (ms davMultistatus) responseForHref(t *testing.T, want string) davResponse {
	t.Helper()
	target := canonicalHref(want)
	var found []davResponse
	for _, resp := range ms.Responses {
		for _, href := range resp.Hrefs {
			if canonicalHref(href) == target {
				found = append(found, resp)
				break
			}
		}
	}
	switch len(found) {
	case 1:
		return found[0]
	case 0:
		t.Fatalf("no DAV:response for href %s; got %v", target, ms.hrefs())
	default:
		t.Fatalf("%d DAV:response elements for href %s, want exactly 1", len(found), target)
	}
	return davResponse{}
}

// assertHrefs fails unless the multistatus carries exactly these hrefs, in any
// order.
func (ms davMultistatus) assertHrefs(t *testing.T, want ...string) {
	t.Helper()
	got := ms.hrefs()
	wantCanonical := make([]string, len(want))
	for i, href := range want {
		wantCanonical[i] = canonicalHref(href)
	}
	sortedGot := append([]string(nil), got...)
	sort.Strings(sortedGot)
	sort.Strings(wantCanonical)
	if strings.Join(sortedGot, "\n") != strings.Join(wantCanonical, "\n") {
		t.Errorf("multistatus hrefs = %v, want %v", sortedGot, wantCanonical)
	}
}

// assertHref asserts the response carries exactly one DAV:href and that it is
// want. RFC 4918 §14.24 permits several hrefs only in a response whose status
// is a bare DAV:status.
func (r davResponse) assertHref(t *testing.T, want string) {
	t.Helper()
	if len(r.Hrefs) != 1 {
		t.Fatalf("DAV:response carries %d DAV:href elements, want exactly 1: %v", len(r.Hrefs), r.Hrefs)
	}
	if got := canonicalHref(r.Hrefs[0]); got != canonicalHref(want) {
		t.Errorf("DAV:response href = %q, want %q", got, canonicalHref(want))
	}
}

// assertResponseStatus asserts the DAV:status a response carries in place of
// propstats, which RFC 4918 §14.24 uses when one status covers the whole
// resource — a calendar-multiget href that resolves to nothing, for instance.
func (r davResponse) assertResponseStatus(t *testing.T, wantStatus int) {
	t.Helper()
	if r.Status == "" {
		t.Fatalf("DAV:response for %v carries no DAV:status", r.Hrefs)
	}
	if got := statusCodeFromLine(t, r.Status); got != wantStatus {
		t.Errorf("DAV:response for %v status = %d, want %d", r.Hrefs, got, wantStatus)
	}
}

// responseFromElement retypes a DAV:response that appears somewhere other than
// as a direct child of DAV:multistatus — RFC 3253 §3.8 inlines one inside an
// expanded property — so the nested document is asserted with the same typed
// helpers, and against the same content models, as a top-level response.
func responseFromElement(t *testing.T, el davElement) davResponse {
	t.Helper()
	if el.Name != davQN("response") {
		t.Fatalf("element = %s, want %s", qnString(el.Name), qnString(davQN("response")))
	}
	resp, err := parseResponse(el)
	if err != nil {
		t.Fatalf("inlined DAV:response: %v", err)
	}
	return resp
}

// statusCodeFromLine parses an RFC 4918 §14.28 status line such as
// "HTTP/1.1 200 OK". The element carries an RFC 2616 Status-Line, so every part
// of it is checked: a bare code, an unparseable HTTP-Version, a status code
// that is not exactly three digits, and a missing Reason-Phrase all fail.
// Anything looser lets a mutation of the DAV status serialization satisfy the
// exact-status assertions built on this.
func statusCodeFromLine(t *testing.T, line string) int {
	t.Helper()
	code, err := parseStatusLine(line)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return code
}

// parseStatusLine is the whole of that check, split out so the malformed
// spellings can be pinned by a table rather than by a test that must survive
// its own t.Fatalf.
//
// RFC 2616 §6.1 gives the production as
//
//	Status-Line = HTTP-Version SP Status-Code SP Reason-Phrase CRLF
//
// so the two separators are one space each and are parsed as such: a tab, a
// repeated space or a padded field is a malformed line rather than whitespace
// to fold away. The Reason-Phrase is *<TEXT, excluding CR, LF>, which admits
// the empty phrase, so "HTTP/1.1 200 " is well formed and only the second SP
// is required. Reading the raw character data rather than the trimmed value is
// what keeps that case distinguishable from "HTTP/1.1 200", which is not.
func parseStatusLine(line string) (int, error) {
	const want = "want an RFC 2616 §6.1 Status-Line `HTTP/1.1 <code> <reason>`"
	version, rest, ok := strings.Cut(line, " ")
	if !ok {
		return 0, fmt.Errorf("malformed DAV:status %q, %s", line, want)
	}
	if _, _, ok := http.ParseHTTPVersion(version); !ok {
		return 0, fmt.Errorf("malformed HTTP-Version %q in DAV:status %q, %s", version, line, want)
	}
	code, reason, ok := strings.Cut(rest, " ")
	if !ok {
		return 0, fmt.Errorf("DAV:status %q carries no Reason-Phrase separator, %s", line, want)
	}
	if !isThreeDigitStatusCode(code) {
		return 0, fmt.Errorf("status code %q in DAV:status %q is not exactly three digits, %s", code, line, want)
	}
	if strings.ContainsAny(reason, "\r\n") {
		return 0, fmt.Errorf("Reason-Phrase %q in DAV:status %q carries CR or LF, which RFC 2616 §6.1 excludes", reason, line)
	}
	parsed, err := strconv.Atoi(code)
	if err != nil {
		return 0, fmt.Errorf("malformed status code in DAV:status %q: %v", line, err)
	}
	return parsed, nil
}

// isThreeDigitStatusCode reports the RFC 2616 §6.1.1 Status-Code production.
// The digit check is what rejects a zero-padded "0200" or a signed "+99",
// both of which strconv.Atoi would answer with a plausible-looking code.
func isThreeDigitStatusCode(field string) bool {
	if len(field) != 3 {
		return false
	}
	for i := 0; i < len(field); i++ {
		if field[i] < '0' || field[i] > '9' {
			return false
		}
	}
	return true
}

// findProp locates name across r's propstats. It fails when the property
// appears in more than one propstat, which RFC 4918 §9.1 forbids.
func (r davResponse) findProp(t *testing.T, name xml.Name) (davElement, int, bool) {
	t.Helper()
	var (
		found  davElement
		status int
		hits   int
	)
	for _, ps := range r.Propstats {
		for _, p := range ps.Prop.Props {
			if p.Name != name {
				continue
			}
			hits++
			found = p
			status = statusCodeFromLine(t, ps.Status)
		}
	}
	if hits > 1 {
		t.Errorf("property %s appears in %d propstats, want at most 1", qnString(name), hits)
	}
	return found, status, hits > 0
}

func (r davResponse) propNames() []xml.Name {
	var names []xml.Name
	for _, ps := range r.Propstats {
		for _, p := range ps.Prop.Props {
			names = append(names, p.Name)
		}
	}
	return names
}

// assertPropStatus asserts name appears exactly once across r's propstats and
// that its propstat carries wantStatus. It returns the element so callers can
// go on to assert its value or children.
func (r davResponse) assertPropStatus(t *testing.T, name xml.Name, wantStatus int) davElement {
	t.Helper()
	el, status, ok := r.findProp(t, name)
	if !ok {
		t.Fatalf("property %s is in no propstat; response carries: %s", qnString(name), qnList(r.propNames()))
	}
	if status != wantStatus {
		t.Errorf("property %s is in the %d propstat, want %d", qnString(name), status, wantStatus)
	}
	return el
}

// assertPropValue asserts placement in a wantStatus propstat and an exact
// trimmed text value.
func (r davResponse) assertPropValue(t *testing.T, name xml.Name, wantStatus int, want string) {
	t.Helper()
	el := r.assertPropStatus(t, name, wantStatus)
	text, err := scalarText(el)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(text); got != want {
		t.Errorf("property %s = %q, want %q", qnString(name), got, want)
	}
}

// assertPropDateTime asserts name is served at 200 and carries an RFC 5545 UTC
// DATE-TIME, returning the parsed instant. RFC 4791 §5.2.6/§5.2.7 fix that form
// for min-date-time and max-date-time, so a local-time or offset spelling is a
// failure rather than something to normalize away.
func (r davResponse) assertPropDateTime(t *testing.T, name xml.Name) time.Time {
	t.Helper()
	el := r.assertPropStatus(t, name, http.StatusOK)
	text, err := scalarText(el)
	if err != nil {
		t.Fatal(err)
	}
	value := strings.TrimSpace(text)
	parsed, err := time.Parse("20060102T150405Z", value)
	if err != nil {
		t.Fatalf("property %s = %q, want an RFC 5545 UTC DATE-TIME (YYYYMMDDTHHMMSSZ): %v", qnString(name), value, err)
	}
	return parsed
}

// assertPropInt asserts name is served at 200 and carries a positive integer,
// which is the value form RFC 4791 §5.2.5/§5.2.8/§5.2.9 give the numeric limit
// properties.
func (r davResponse) assertPropInt(t *testing.T, name xml.Name) int64 {
	t.Helper()
	el := r.assertPropStatus(t, name, http.StatusOK)
	text, err := scalarText(el)
	if err != nil {
		t.Fatal(err)
	}
	value := strings.TrimSpace(text)
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		t.Fatalf("property %s = %q, want a base-10 integer: %v", qnString(name), value, err)
	}
	if parsed <= 0 {
		t.Errorf("property %s = %d, want a positive limit", qnString(name), parsed)
	}
	return parsed
}

// assertPropAbsent asserts name appears in no propstat at all. This is the
// correct assertion for a property excluded from DAV:allprop: absent, not
// present with a 404.
func (r davResponse) assertPropAbsent(t *testing.T, name xml.Name) {
	t.Helper()
	if _, status, ok := r.findProp(t, name); ok {
		t.Errorf("property %s is present in the %d propstat, want absent", qnString(name), status)
	}
}

// assertPropHrefs asserts name is served at 200 and carries exactly these
// DAV:href children, compared canonically and order-insensitively. The home
// sets, principal-URL, current-user-principal and principal-collection-set all
// take this shape, and a child that is not a DAV:href is a failure.
func (r davResponse) assertPropHrefs(t *testing.T, name xml.Name, want ...string) {
	t.Helper()
	el := r.assertPropStatus(t, name, http.StatusOK)
	if text := strings.TrimSpace(el.Text); text != "" {
		t.Errorf("property %s carries character data %q, want DAV:href children only", qnString(name), text)
	}
	got := make([]string, 0, len(el.Children))
	for _, child := range el.Children {
		if child.Name != davQN("href") {
			t.Errorf("property %s child = %s, want %s", qnString(name), qnString(child.Name), qnString(davQN("href")))
			continue
		}
		href, err := hrefText(child)
		if err != nil {
			t.Errorf("property %s: %v", qnString(name), err)
			continue
		}
		got = append(got, canonicalHref(href))
	}
	wantCanonical := make([]string, len(want))
	for i, href := range want {
		wantCanonical[i] = canonicalHref(href)
	}
	sort.Strings(got)
	sort.Strings(wantCanonical)
	if strings.Join(got, "\n") != strings.Join(wantCanonical, "\n") {
		t.Errorf("property %s hrefs = %v, want %v", qnString(name), got, wantCanonical)
	}
}

// assertPropChildNames asserts the exact set of direct child QNames under name,
// order-insensitive. Used for resourcetype, supported-report-set,
// current-user-privilege-set and supported-calendar-component-set.
func (r davResponse) assertPropChildNames(t *testing.T, name xml.Name, want ...xml.Name) {
	t.Helper()
	el := r.assertPropStatus(t, name, http.StatusOK)
	if got := qnList(el.childNames()); got != qnList(want) {
		t.Errorf("property %s children = %s, want %s", qnString(name), got, qnList(want))
	}
}

// assertSoleChild asserts parent carries exactly one child and that it is
// named want, returning it. RFC 3253 §3.1.5 and RFC 3744 §5.4/§5.5 all define
// single-child wrappers, so an extra sibling is a malformed response rather
// than something to search past.
func assertSoleChild(t *testing.T, parent davElement, want xml.Name) davElement {
	t.Helper()
	if len(parent.Children) != 1 || parent.Children[0].Name != want {
		t.Fatalf("%s children = %s, want exactly %s", qnString(parent.Name), qnList(parent.childNames()), qnString(want))
	}
	return parent.Children[0]
}

// assertSoleHref asserts parent wraps exactly one DAV:href and that it names
// want. It is the single-href counterpart of assertPropHrefs, for the wrappers
// reached through an element rather than by property name: a DAV:principal
// inside an ACE, or a home set already located by assertPropStatus. Reading
// the URI through hrefText is what keeps a padded href from being trimmed into
// agreement here.
func assertSoleHref(t *testing.T, parent davElement, want string) {
	t.Helper()
	href, err := hrefText(assertSoleChild(t, parent, davQN("href")))
	if err != nil {
		t.Fatalf("%s: %v", qnString(parent.Name), err)
	}
	if got := canonicalHref(href); got != canonicalHref(want) {
		t.Errorf("%s href = %q, want %q", qnString(parent.Name), got, canonicalHref(want))
	}
}

// supportedReports returns the QName of every report advertised in
// DAV:supported-report-set, unwrapping the RFC 3253 §3.1.5
// supported-report-set/supported-report/report nesting. Each wrapper must carry
// exactly one child, which is what a flattened, double-wrapped or
// extra-sibling encoding would violate.
func (r davResponse) supportedReports(t *testing.T) []xml.Name {
	t.Helper()
	set := r.assertPropStatus(t, davQN("supported-report-set"), http.StatusOK)
	var reports []xml.Name
	for _, supported := range set.Children {
		if supported.Name != davQN("supported-report") {
			t.Errorf("supported-report-set child = %s, want %s", qnString(supported.Name), qnString(davQN("supported-report")))
			continue
		}
		report := assertSoleChild(t, supported, davQN("report"))
		if len(report.Children) != 1 {
			t.Errorf("DAV:report wraps %d elements, want exactly 1: %s", len(report.Children), qnList(report.childNames()))
			continue
		}
		reports = append(reports, report.Children[0].Name)
	}
	return reports
}

// assertSupportedReports asserts the exact set of advertised reports.
func (r davResponse) assertSupportedReports(t *testing.T, want ...xml.Name) {
	t.Helper()
	if got := qnList(r.supportedReports(t)); got != qnList(want) {
		t.Errorf("supported-report-set advertises %s, want %s", got, qnList(want))
	}
}

// assertSupportedComponents asserts the exact set of component names advertised
// by CALDAV:supported-calendar-component-set (RFC 4791 §5.2.3), which is carried
// in the "name" attribute of each CALDAV:comp child.
func (r davResponse) assertSupportedComponents(t *testing.T, want ...string) {
	t.Helper()
	set := r.assertPropStatus(t, calQN("supported-calendar-component-set"), http.StatusOK)
	if text := strings.TrimSpace(set.Text); text != "" {
		t.Errorf("supported-calendar-component-set carries character data %q, want CALDAV:comp children only", text)
	}
	var got []string
	for _, comp := range set.Children {
		if comp.Name != calQN("comp") {
			t.Errorf("supported-calendar-component-set child = %s, want %s", qnString(comp.Name), qnString(calQN("comp")))
			continue
		}
		text, err := scalarText(comp)
		if err != nil {
			t.Error(err)
			continue
		}
		if strings.TrimSpace(text) != "" {
			t.Errorf("%s carries character data %q, want an empty element", qnString(comp.Name), text)
		}
		name := comp.attr("name")
		if name == "" {
			t.Errorf("%s has no non-empty name attribute", qnString(comp.Name))
		}
		got = append(got, name)
	}
	sortedGot := append([]string(nil), got...)
	sortedWant := append([]string(nil), want...)
	sort.Strings(sortedGot)
	sort.Strings(sortedWant)
	if strings.Join(sortedGot, ",") != strings.Join(sortedWant, ",") {
		t.Errorf("supported-calendar-component-set advertises %v, want %v", sortedGot, sortedWant)
	}
}

// propstatsWithStatus returns every propstat of r whose status is wantStatus.
func (r davResponse) propstatsWithStatus(t *testing.T, wantStatus int) []davPropstat {
	t.Helper()
	var found []davPropstat
	for _, ps := range r.Propstats {
		if statusCodeFromLine(t, ps.Status) == wantStatus {
			found = append(found, ps)
		}
	}
	return found
}

// assertPropstatNames asserts the response carries exactly one propstat with
// wantStatus and that it carries exactly these property QNames, which is what
// catches a property leaking into the wrong propstat.
//
// The cardinality half matters as much as the name set. A response grouping
// one status across several propstats, or carrying an empty one beside the
// populated one, says the same thing to a client and is still a defect no
// concatenated name set can see. Use assertNoPropstatWithStatus to assert a
// status is absent; passing no names here would otherwise be satisfied by an
// empty propstat.
func (r davResponse) assertPropstatNames(t *testing.T, wantStatus int, want ...xml.Name) {
	t.Helper()
	matching := r.propstatsWithStatus(t, wantStatus)
	if len(matching) != 1 {
		t.Errorf("response carries %d propstats with status %d, want exactly 1 (carrying %s)",
			len(matching), wantStatus, qnList(want))
		return
	}
	var got []xml.Name
	for _, p := range matching[0].Prop.Props {
		got = append(got, p.Name)
	}
	if qnList(got) != qnList(want) {
		t.Errorf("%d propstat carries %s, want %s", wantStatus, qnList(got), qnList(want))
	}
}

// assertNoPropstatWithStatus asserts the response carries no propstat with
// wantStatus at all — the correct assertion for "nothing was reported at this
// status", which an empty propstat would not satisfy.
func (r davResponse) assertNoPropstatWithStatus(t *testing.T, wantStatus int) {
	t.Helper()
	for _, ps := range r.propstatsWithStatus(t, wantStatus) {
		t.Errorf("response carries a propstat with status %d, want none; it carries %s",
			wantStatus, qnList(propBagNames(ps.Prop)))
	}
}

func propBagNames(bag davPropBag) []xml.Name {
	names := make([]xml.Name, 0, len(bag.Props))
	for _, p := range bag.Props {
		names = append(names, p.Name)
	}
	return names
}

// assertErrorConditions decodes a standalone DAV:error body and asserts its
// condition elements are exactly want, compared as QNames.
func assertErrorConditions(t *testing.T, rr *httptest.ResponseRecorder, wantStatus int, want ...xml.Name) {
	t.Helper()
	if rr.Code != wantStatus {
		t.Fatalf("status = %d, want %d; body: %s", rr.Code, wantStatus, rr.Body.String())
	}
	root, err := parseRootElement(rr.Body.Bytes(), davQN("error"))
	if err != nil {
		t.Fatalf("decode DAV:error: %v; body: %s", err, rr.Body.String())
	}
	var got []xml.Name
	for _, cond := range root.Children {
		got = append(got, cond.Name)
	}
	if qnList(got) != qnList(want) {
		t.Errorf("DAV:error conditions = %s, want %s", qnList(got), qnList(want))
	}
}
