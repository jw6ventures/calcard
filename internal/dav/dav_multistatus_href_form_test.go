package dav

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// hrefFormViolations requires every DAV:href naming a response to share one
// format. RFC 4918 §8.3 lets a server answer with relative references or full
// URIs, but every href in one multistatus must use the same one, because
// clients that do not implement full reference resolution compare them as
// strings.
func hrefFormViolations(root davElement) []string {
	first, firstForm := "", ""
	var violations []string
	for i, response := range root.childrenNamed(davQN("response")) {
		for _, href := range response.childrenNamed(davQN("href")) {
			form := hrefForm(href.Text)
			if firstForm == "" {
				first, firstForm = href.Text, form
				continue
			}
			if form != firstForm {
				violations = append(violations, fmt.Sprintf("response #%d: DAV:href %q is %s while %q is %s; RFC 4918 §8.3 requires one format",
					i+1, href.Text, form, first, firstForm))
			}
		}
	}
	return violations
}

func hrefForm(href string) string {
	u, err := url.Parse(href)
	switch {
	case err != nil:
		return "unparseable"
	case u.Scheme != "":
		return "a full URI"
	case strings.HasPrefix(href, "/"):
		return "an absolute path"
	}
	return "a relative reference"
}

func TestStrictMultistatusRequiresOneHrefFormat(t *testing.T) {
	okEtag := strictTestPropstat("200 OK", "<D:getetag/>")
	mixed := strictTestMultistatus(
		strictTestPropResponse("/dav/calendars/1/", okEtag),
		strictTestPropResponse("https://example.com/dav/calendars/1/a.ics", okEtag),
		strictTestPropResponse("b.ics", okEtag),
	)
	violations := strictMultistatusViolations(mixed, nil)
	if len(violations) != 2 || !strings.Contains(violations[0], "is a full URI") || !strings.Contains(violations[1], "is a relative reference") {
		t.Errorf("violations for mixed href formats = %q, want one per href off the first's format", violations)
	}
	uniform := strictTestMultistatus(strictTestPropResponse("/dav/calendars/1/", okEtag), strictTestPropResponse("/dav/calendars/1/a.ics", okEtag))
	if violations := strictMultistatusViolations(uniform, nil); len(violations) != 0 {
		t.Errorf("violations for uniform absolute paths = %q, want none", violations)
	}
}

// RFC 4918 §8.3, §14.7 and §13: a Depth infinity PROPFIND over members whose
// names need percent-encoding, carry other extensions, or hold a literal "%",
// and collections reached by slug or by a name with a space, answers with one
// well-formed, unique href per resource.
func TestDepthInfinityPropfindHrefsAreWellFormedAndUnique(t *testing.T) {
	h, user := spellingServer(t)
	for _, target := range []string{
		"/dav/calendars/1/team%20standup.ics",
		"/dav/calendars/1/100%25.ics",
		"/dav/calendars/1/caf%C3%A9.ics",
		"/dav/calendars/1/uid@host.example.com",
		"/dav/addressbooks/6/x%2By.vcf",
	} {
		if rr := putMember(h, user, target, "uid-"+target); rr.Code != http.StatusCreated {
			t.Fatalf("PUT %s = %d: %s", target, rr.Code, rr.Body.String())
		}
	}
	for _, target := range []string{"/dav/", "/dav/calendars/work/", "/dav/addressbooks/My%20Book/"} {
		rr := serveDirectAs(h.Propfind, user, "PROPFIND", target, "infinity", getetagPropfind)
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("PROPFIND %s = %d: %s", target, rr.Code, rr.Body.String())
		}
		assertStrictMultistatus(t, rr.Body.Bytes(), nil)
	}
}
