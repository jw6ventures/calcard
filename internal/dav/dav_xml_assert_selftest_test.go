package dav

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// --- helper self-tests -----------------------------------------------------

func TestDavElementDecodeIsPrefixIndependent(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "server prefixes",
			body: `<d:multistatus xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
				`<d:response><d:href>/dav/calendars/1/</d:href><d:propstat><d:prop>` +
				`<d:displayname>Work</d:displayname><cal:calendar-description>Desc</cal:calendar-description>` +
				`</d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>`,
		},
		{
			name: "uppercase prefixes",
			body: `<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<D:response><D:href>/dav/calendars/1/</D:href><D:propstat><D:prop>` +
				`<D:displayname>Work</D:displayname><C:calendar-description>Desc</C:calendar-description>` +
				`</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>`,
		},
		{
			name: "default namespace",
			body: `<multistatus xmlns="DAV:" xmlns:x="urn:ietf:params:xml:ns:caldav">` +
				`<response><href>/dav/calendars/1/</href><propstat><prop>` +
				`<displayname>Work</displayname><x:calendar-description>Desc</x:calendar-description>` +
				`</prop><status>HTTP/1.1 200 OK</status></propstat></response></multistatus>`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			rr.Code = http.StatusMultiStatus
			rr.Body.WriteString(tt.body)

			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, "/dav/calendars/1/")
			resp := ms.responseForHref(t, "/dav/calendars/1/")
			resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Work")
			resp.assertPropValue(t, calQN("calendar-description"), http.StatusOK, "Desc")
			resp.assertPropAbsent(t, davQN("getetag"))
		})
	}
}

func TestDecodeMultistatusAcceptsProductionEncoding(t *testing.T) {
	payload := newMultistatus([]response{{
		Href: "/dav/calendars/1/",
		Propstat: []propstat{{
			Prop:   prop{DisplayName: langStringPtr("Work", nil)},
			Status: httpStatusOK,
		}, {
			PropNames: []xml.Name{davQN("getetag")},
			Status:    httpStatusNotFound,
		}},
	}}, "")

	rr := httptest.NewRecorder()
	writeMultiStatus(rr, payload)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Work")
	resp.assertPropStatus(t, davQN("getetag"), http.StatusNotFound)
	resp.assertPropstatNames(t, http.StatusOK, davQN("displayname"))
	resp.assertPropstatNames(t, http.StatusNotFound, davQN("getetag"))
}

func TestDecodeMultistatusAgainstHandlerResponse(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work", UpdatedAt: store.Now()}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(
		`<d:propfind xmlns:d="DAV:"><d:prop><d:resourcetype/><d:displayname/></d:prop></d:propfind>`))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertPropChildNames(t, davQN("resourcetype"), davQN("collection"), calQN("calendar"))
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Work")
}

func TestCanonicalHref(t *testing.T) {
	tests := []struct {
		raw  string
		want string
	}{
		{"/dav/calendars/1/", "/dav/calendars/1/"},
		{"/dav/calendars/1/event.ics", "/dav/calendars/1/event.ics"},
		// RFC 3986 §6.2.2.1: scheme and host are case-insensitive, the rest is not.
		{"HTTP://Example.COM/dav/Calendars/1/", "http://example.com/dav/Calendars/1/"},
		// §3.2.1 userinfo is part of the authority and is kept whole.
		{"https://Alice@Example.COM/dav/", "https://Alice@example.com/dav/"},
		// §3 opaque part of a non-hierarchical URI, the RFC 6638 §2.4.1 form.
		{"MAILTO:alice@Example.com", "mailto:alice@Example.com"},
		// §6.2.2.2: unreserved escapes decode, reserved escapes keep an
		// upper-cased percent form.
		{"/dav/calendars/1/%61%2Db.ics", "/dav/calendars/1/a-b.ics"},
		{"/dav/calendars/1/a%20b.ics", "/dav/calendars/1/a%20b.ics"},
		{"/dav/calendars/1/a%2fb.ics", "/dav/calendars/1/a%2Fb.ics"},
	}
	for _, tt := range tests {
		if got := canonicalHref(tt.raw); got != tt.want {
			t.Errorf("canonicalHref(%q) = %q, want %q", tt.raw, got, tt.want)
		}
	}
}

// TestCanonicalHrefDistinguishesDistinctURIs pins the negative half: each pair
// below denotes a different resource, so canonicalHref must not fold them
// together. "collection versus resource" guards the trailing slash, and the
// last four guard the userinfo of the authority, a non-hierarchical URI's
// opaque part, and the white space around the input.
func TestCanonicalHrefDistinguishesDistinctURIs(t *testing.T) {
	tests := []struct {
		name string
		a    string
		b    string
	}{
		{"encoded slash", "/dav/calendars/1/a%2Fb.ics", "/dav/calendars/1/a/b.ics"},
		{"foreign authority", "http://evil.example.net/dav/calendars/1/", "/dav/calendars/1/"},
		{"different authority", "http://a.example.com/dav/calendars/1/", "http://b.example.com/dav/calendars/1/"},
		{"query string", "/dav/calendars/1/?export", "/dav/calendars/1/"},
		{"fragment", "/dav/calendars/1/event.ics#vevent", "/dav/calendars/1/event.ics"},
		{"dot-dot segment", "/dav/calendars/1/../2/", "/dav/calendars/2/"},
		{"dot segment", "/dav/calendars/1/./event.ics", "/dav/calendars/1/event.ics"},
		{"empty segment", "/dav/calendars/1//event.ics", "/dav/calendars/1/event.ics"},
		{"collection versus resource", "/dav/calendars/1/", "/dav/calendars/1"},
		{"userinfo", "https://alice@cal.example/dav/calendars/1/", "https://cal.example/dav/calendars/1/"},
		{"different userinfo", "https://alice@cal.example/x", "https://bob@cal.example/x"},
		{"opaque mailbox", "mailto:alice@example.com", "mailto:bob@example.com"},
		{"whitespace padding", "  /dav/calendars/1/  ", "/dav/calendars/1/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, other := canonicalHref(tt.a), canonicalHref(tt.b); got == other {
				t.Errorf("canonicalHref(%q) == canonicalHref(%q) == %q, want distinct URIs", tt.a, tt.b, got)
			}
		})
	}
}

// TestParseMultistatusRejectsMalformedDocuments pins the negative half of the
// decode path. Every case below decodes without complaint under struct-tag
// unmarshalling — the unknown and duplicate elements are discarded or merged,
// the trailing content is never read — so each one would have reached an
// assertion advertised as exact and passed it.
func TestParseMultistatusRejectsMalformedDocuments(t *testing.T) {
	const (
		msOpen  = `<d:multistatus xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">`
		msClose = `</d:multistatus>`
		okPS    = `<d:propstat><d:prop><d:displayname>Work</d:displayname></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat>`
	)
	href := `<d:href>/dav/calendars/1/</d:href>`

	tests := []struct {
		name string
		body string
	}{
		{
			name: "unknown child of multistatus",
			body: msOpen + `<d:response>` + href + okPS + `</d:response><d:propstat/>` + msClose,
		},
		{
			name: "unknown child of response",
			body: msOpen + `<d:response>` + href + okPS + `<d:prop/></d:response>` + msClose,
		},
		{
			name: "unknown child of propstat",
			body: msOpen + `<d:response>` + href + `<d:propstat><d:prop/><d:status>HTTP/1.1 200 OK</d:status><d:href>/x/</d:href></d:propstat></d:response>` + msClose,
		},
		{
			name: "duplicate prop in one propstat",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><d:displayname>Work</d:displayname></d:prop><d:prop><d:displayname>Home</d:displayname></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat>` +
				`</d:response>` + msClose,
		},
		{
			name: "duplicate status in one propstat",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop/><d:status>HTTP/1.1 200 OK</d:status><d:status>HTTP/1.1 404 Not Found</d:status></d:propstat>` +
				`</d:response>` + msClose,
		},
		{
			name: "propstat without a status",
			body: msOpen + `<d:response>` + href + `<d:propstat><d:prop/></d:propstat></d:response>` + msClose,
		},
		{
			name: "duplicate sync-token",
			body: msOpen + `<d:sync-token>1</d:sync-token><d:sync-token>2</d:sync-token>` + msClose,
		},
		{
			name: "response without an href",
			body: msOpen + `<d:response>` + okPS + `</d:response>` + msClose,
		},
		{
			name: "response with neither propstat nor status",
			body: msOpen + `<d:response>` + href + `</d:response>` + msClose,
		},
		{
			name: "response with both propstat and a bare status",
			body: msOpen + `<d:response>` + href + okPS + `<d:status>HTTP/1.1 404 Not Found</d:status></d:response>` + msClose,
		},
		{
			// The §14.24 alternation is about which children are present, not
			// about what they carry, so an empty DAV:status is as much a second
			// branch of it as a populated one.
			name: "response with propstat and an empty bare status",
			body: msOpen + `<d:response>` + href + okPS + `<d:status/></d:response>` + msClose,
		},
		{
			name: "response with an empty bare status alone",
			body: msOpen + `<d:response>` + href + `<d:status/></d:response>` + msClose,
		},
		{
			name: "propstat with an empty status",
			body: msOpen + `<d:response>` + href + `<d:propstat><d:prop/><d:status/></d:propstat></d:response>` + msClose,
		},
		{
			name: "propstat with a malformed status line",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop/><d:status>HTTP/1.1 0200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "undeclared namespace prefix",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><dx:displayname>Work</dx:displayname></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat>` +
				`</d:response>` + msClose,
		},
		{
			name: "several hrefs alongside propstat",
			body: msOpen + `<d:response>` + href + `<d:href>/dav/calendars/2/</d:href>` + okPS + `</d:response>` + msClose,
		},
		{
			name: "propstat with its status before its prop",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:status>HTTP/1.1 200 OK</d:status><d:prop><d:displayname>Work</d:displayname></d:prop></d:propstat>` +
				`</d:response>` + msClose,
		},
		{
			name: "response with its propstat before its href",
			body: msOpen + `<d:response>` + okPS + href + `</d:response>` + msClose,
		},
		{
			name: "sync-token before the responses",
			body: msOpen + `<d:sync-token>1</d:sync-token><d:response>` + href + okPS + `</d:response>` + msClose,
		},
		{
			name: "character data inside multistatus",
			body: msOpen + `garbage<d:response>` + href + okPS + `</d:response>` + msClose,
		},
		{
			name: "character data inside response",
			body: msOpen + `<d:response>` + href + `garbage` + okPS + `</d:response>` + msClose,
		},
		{
			name: "character data inside propstat",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop/>garbage<d:status>HTTP/1.1 200 OK</d:status></d:propstat>` +
				`</d:response>` + msClose,
		},
		{
			name: "undeclared HTML entity",
			body: msOpen + `<d:response><d:href>/dav/calendars/1/a&nbsp;b/</d:href>` + okPS + `</d:response>` + msClose,
		},
		{
			name: "whitespace-padded href",
			body: msOpen + `<d:response><d:href>  /dav/calendars/1/  </d:href>` + okPS + `</d:response>` + msClose,
		},
		{
			name: "href with an element child",
			body: msOpen + `<d:response><d:href>/dav/<d:displayname>hidden</d:displayname></d:href>` + okPS + `</d:response>` + msClose,
		},
		{
			name: "propstat status with an element child",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop/><d:status>HTTP/1.1 200 OK<d:displayname>hidden</d:displayname></d:status></d:propstat>` +
				`</d:response>` + msClose,
		},
		{
			name: "bare response status with an element child",
			body: msOpen + `<d:response>` + href +
				`<d:status>HTTP/1.1 404 Not Found<d:displayname>hidden</d:displayname></d:status></d:response>` + msClose,
		},
		{
			name: "sync-token with an element child",
			body: msOpen + `<d:sync-token>1<d:displayname>hidden</d:displayname></d:sync-token>` + msClose,
		},
		{
			// The shape a dead property re-emitted from storage takes when the
			// encoder writes a declaration for the resolved namespace and also
			// copies the xmlns attribute the decoder left behind.
			name: "property child carrying xmlns twice",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><meta xmlns="urn:example:custom"><child xmlns="urn:example:custom" xmlns="urn:example:custom">v</child></meta></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "element carrying an ordinary attribute twice",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><cal:supported-calendar-component-set><cal:comp name="VEVENT" name="VTODO"/></cal:supported-calendar-component-set></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "element carrying one attribute under two prefixes for one namespace",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><meta xmlns="urn:example:custom" xmlns:a="urn:example:z" xmlns:b="urn:example:z" a:k="1" b:k="2"/></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "XML declaration inside an element",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><meta xmlns="urn:example:custom">` + `<?xml version="1.0"?>` + `</meta></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "DOCTYPE inside an element",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><meta xmlns="urn:example:custom">` + `<!DOCTYPE a>` + `</meta></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "control character in a comment",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><meta xmlns="urn:example:custom">` + "<!--\x01-->" + `</meta></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "name with an empty prefix",
			body: msOpen + `<d:response>` + href +
				`<d:propstat><d:prop><meta xmlns="urn:example:custom">` + `<:a/>` + `</meta></d:prop>` +
				`<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>` + msClose,
		},
		{
			name: "wrong root element",
			body: `<d:propfind xmlns:d="DAV:"/>`,
		},
		{
			name: "second root element",
			body: msOpen + msClose + msOpen + msClose,
		},
		{
			name: "trailing character data",
			body: msOpen + msClose + `garbage`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseMultistatus([]byte(tt.body)); err == nil {
				t.Errorf("parseMultistatus accepted a malformed document: %s", tt.body)
			}
		})
	}
}

// parseACE decodes a hand-written DAV:ace for the ACE model self-tests.
func parseACE(t *testing.T, body string) davElement {
	t.Helper()
	ace, err := parseRootElement([]byte(body), davQN("ace"))
	if err != nil {
		t.Fatalf("decode DAV:ace: %v; body: %s", err, body)
	}
	return ace
}

// TestACEModelChecksRejectMalformedACEs pins the negative half of the ACL
// helpers. Every ACE below yields a clean principal and privilege set under a
// "take the first matching child" reading, yet every one of them says
// something RFC 3744 §5.5 gives an ACE no way to say.
func TestACEModelChecksRejectMalformedACEs(t *testing.T) {
	const (
		open      = `<d:ace xmlns:d="DAV:">`
		close     = `</d:ace>`
		principal = `<d:principal><d:href>/dav/principals/2/</d:href></d:principal>`
		grantRead = `<d:grant><d:privilege><d:read/></d:privilege></d:grant>`
	)

	t.Run("ace", func(t *testing.T) {
		tests := []struct {
			name string
			body string
		}{
			{"two principals", open + principal + `<d:principal><d:all/></d:principal>` + grantRead + close},
			{"principal and invert", open + principal + `<d:invert>` + principal + `</d:invert>` + grantRead + close},
			{"no principal", open + grantRead + close},
			{"grant and deny", open + principal + grantRead + `<d:deny><d:privilege><d:write/></d:privilege></d:deny>` + close},
			{"neither grant nor deny", open + principal + close},
			{"two grants", open + principal + grantRead + grantRead + close},
			{"grant before principal", open + grantRead + principal + close},
			{"unknown child", open + principal + grantRead + `<d:href>/dav/principals/3/</d:href>` + close},
			{"character data", open + principal + `garbage` + grantRead + close},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				if err := checkACEModel(parseACE(t, tt.body)); err == nil {
					t.Errorf("checkACEModel accepted an ACE with %s: %s", tt.name, tt.body)
				}
			})
		}
	})

	t.Run("principal", func(t *testing.T) {
		tests := []struct {
			name string
			body string
		}{
			{"two principal forms", `<d:href>/dav/principals/2/</d:href><d:all/>`},
			{"two hrefs", `<d:href>/dav/principals/2/</d:href><d:href>/dav/principals/3/</d:href>`},
			{"no principal form", ``},
			{"unknown child", `<d:href>/dav/principals/2/</d:href><d:privilege><d:read/></d:privilege>`},
			{"character data", `garbage<d:all/>`},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				el := parseACE(t, open+`<d:principal>`+tt.body+`</d:principal>`+grantRead+close).
					child(t, davQN("principal"))
				if err := checkACEPrincipalModel(el); err == nil {
					t.Errorf("checkACEPrincipalModel accepted a principal with %s: %s", tt.name, tt.body)
				}
			})
		}
	})

	t.Run("grant", func(t *testing.T) {
		tests := []struct {
			name string
			body string
		}{
			{"no privilege", ``},
			{"empty privilege", `<d:privilege/>`},
			{"privilege wrapping two elements", `<d:privilege><d:read/><d:write/></d:privilege>`},
			{"unknown child", `<d:privilege><d:read/></d:privilege><d:read/>`},
			{"character data", `garbage<d:privilege><d:read/></d:privilege>`},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				el := parseACE(t, open+principal+`<d:grant>`+tt.body+`</d:grant>`+close).
					child(t, davQN("grant"))
				if err := checkPrivilegeContainerModel(el); err == nil {
					t.Errorf("checkPrivilegeContainerModel accepted a grant with %s: %s", tt.name, tt.body)
				}
			})
		}
	})
}

// TestACEHelpersReadAConformingACE is the positive half: the optional DAV:invert
// alternative aside, an ACE spelled exactly as RFC 3744 §5.5 admits passes every
// check and reads back the principal and the privileges it names, in order.
func TestACEHelpersReadAConformingACE(t *testing.T) {
	ace := parseACE(t, `<d:ace xmlns:d="DAV:">`+
		`<d:principal><d:authenticated/></d:principal>`+
		`<d:deny><d:privilege><d:write/></d:privilege><d:privilege><d:read/></d:privilege></d:deny>`+
		`<d:protected/>`+
		`</d:ace>`)

	if err := checkACEModel(ace); err != nil {
		t.Fatalf("checkACEModel rejected a conforming ACE: %v", err)
	}
	if got, want := qnList(acePrincipals(t, ace)), qnString(davQN("authenticated")); got != want {
		t.Errorf("ACE principal = %s, want %s", got, want)
	}
	want := qnList([]xml.Name{davQN("write"), davQN("read")})
	if got := qnList(acePrivileges(t, ace, davQN("deny"))); got != want {
		t.Errorf("ACE denies %s, want %s", got, want)
	}
}

// TestParseDAVDocumentAcceptsAnyDeclaredNamespaceURI pins that namespace
// resolution is decided by the document's declarations rather than by the shape
// of the namespace name. A namespace name is any URI, so a dead property stored
// under an RFC 4151 tag: URI or a bare-scheme URI resolves exactly as the
// http:// and urn: forms the DAV specifications use.
func TestParseDAVDocumentAcceptsAnyDeclaredNamespaceURI(t *testing.T) {
	body := `<d:multistatus xmlns:d="DAV:" xmlns:t="tag:example.com,2026:props" xmlns:m="mid:calcard">` +
		`<d:response><d:href>/dav/calendars/1/</d:href><d:propstat><d:prop>` +
		`<t:tagged>a</t:tagged><m:opaque>b</m:opaque>` +
		`</d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>`

	ms, err := parseMultistatus([]byte(body))
	if err != nil {
		t.Fatalf("parseMultistatus rejected declared non-HTTP namespaces: %v", err)
	}
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertPropValue(t, qn("tag:example.com,2026:props", "tagged"), http.StatusOK, "a")
	resp.assertPropValue(t, qn("mid:calcard", "opaque"), http.StatusOK, "b")
}

// TestNamespaceBindingsAreScopedByPrefix pins that names resolve through the
// prefix-to-URI bindings in scope, per XML Namespaces §6.1.
//
// The two negative cases are what a set of in-scope namespace *URIs* cannot
// express, whichever way it is scoped. A namespace name and a prefix are
// different things that happen to both be strings, so a document declaring
// xmlns:x="t" puts the string "t" in the URI set, and an unbound t: prefix then
// matches it. A dead property holds whatever XML a client stored, so it is the
// client that would choose the collision.
func TestNamespaceBindingsAreScopedByPrefix(t *testing.T) {
	const (
		status = `<d:status>HTTP/1.1 200 OK</d:status>`
		tagNS  = "tag:example.com,2026:props"
	)
	response := func(href, prop string) string {
		return `<d:response><d:href>` + href + `</d:href><d:propstat><d:prop>` +
			prop + `</d:prop>` + status + `</d:propstat></d:response>`
	}

	rejected := []struct {
		name string
		body string
	}{
		{
			// The declaration is in scope on the document element, and still
			// binds the prefix "x" rather than the prefix "t".
			name: "prefix matching a namespace name declared in scope",
			body: `<d:multistatus xmlns:d="DAV:" xmlns:x="t">` +
				response("/dav/calendars/1/", `<t:tagged>a</t:tagged>`) +
				`</d:multistatus>`,
		},
		{
			name: "prefix bound only by a later sibling",
			body: `<d:multistatus xmlns:d="DAV:">` +
				response("/dav/calendars/1/", `<t:tagged>a</t:tagged>`) +
				response("/dav/calendars/2/", `<x:dead xmlns:x="t">b</x:dead>`) +
				`</d:multistatus>`,
		},
		{
			name: "prefix bound only by a descendant",
			body: `<d:multistatus xmlns:d="DAV:">` +
				response("/dav/calendars/1/", `<t:outer><t:inner xmlns:t="`+tagNS+`"/></t:outer>`) +
				`</d:multistatus>`,
		},
		{
			// XML Namespaces §6.1 scopes attribute prefixes the same way.
			name: "attribute carrying an unbound prefix",
			body: `<d:multistatus xmlns:d="DAV:" xmlns:cal="` + nsCalDAV + `">` +
				response("/dav/calendars/1/", `<cal:comp t:name="VEVENT"/>`) +
				`</d:multistatus>`,
		},
		{
			name: "rebinding the reserved xml prefix",
			body: `<d:multistatus xmlns:d="DAV:" xmlns:xml="urn:not-the-xml-namespace">` +
				response("/dav/calendars/1/", `<d:displayname>Work</d:displayname>`) +
				`</d:multistatus>`,
		},
		{
			// The resolved attribute name is the one xml:lang resolves to, so
			// only the declaration itself distinguishes this from a conforming
			// language attribute.
			name: "binding another prefix to the reserved xml namespace",
			body: `<d:multistatus xmlns:d="DAV:">` +
				response("/dav/calendars/1/",
					`<x:dead xmlns:x="`+tagNS+`" xmlns:ns1="`+xmlNamespaceURI+`" ns1:lang="en">a</x:dead>`) +
				`</d:multistatus>`,
		},
		{
			name: "declaring the reserved xml namespace as the default one",
			body: `<d:multistatus xmlns:d="DAV:">` +
				response("/dav/calendars/1/", `<x:dead xmlns:x="`+tagNS+`" xmlns="`+xmlNamespaceURI+`"><lang/></x:dead>`) +
				`</d:multistatus>`,
		},
	}
	for _, tt := range rejected {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseMultistatus([]byte(tt.body)); err == nil {
				t.Errorf("parseMultistatus accepted %s", tt.name)
			}
		})
	}

	// The positive half: a declaration on the element that uses the prefix
	// binds that element and its descendants, and an inner rebinding applies
	// only inside.
	t.Run("declaration binds the element and its descendants", func(t *testing.T) {
		body := `<d:multistatus xmlns:d="DAV:">` +
			response("/dav/calendars/1/",
				`<t:outer xmlns:t="`+tagNS+`"><t:inner>a</t:inner><t:inner xmlns:t="mid:calcard">b</t:inner></t:outer>`) +
			`</d:multistatus>`
		ms, err := parseMultistatus([]byte(body))
		if err != nil {
			t.Fatalf("parseMultistatus rejected an in-scope declaration: %v", err)
		}
		outer := ms.responseForHref(t, "/dav/calendars/1/").
			assertPropStatus(t, qn(tagNS, "outer"), http.StatusOK)
		if got := qnList(outer.childNames()); got != qnList([]xml.Name{qn(tagNS, "inner"), qn("mid:calcard", "inner")}) {
			t.Errorf("children = %s, want one inner in each namespace", got)
		}
	})
}

// TestAttributeNamespacesFollowXMLNames pins XML Namespaces §6.2: the default
// declaration applies to element names and never to attribute names, and the
// "xml" prefix is bound by the specification rather than by the document.
// RFC 4791 §5.2.1 puts xml:lang on calendar-description and §9.6.1 gives
// CALDAV:comp an unqualified "name", so both spellings reach these assertions.
func TestAttributeNamespacesFollowXMLNames(t *testing.T) {
	body := `<multistatus xmlns="DAV:">` +
		`<response><href>/dav/calendars/1/</href><propstat><prop>` +
		`<c:comp xmlns:c="` + nsCalDAV + `" name="VEVENT"/>` +
		`<c:calendar-description xmlns:c="` + nsCalDAV + `" xml:lang="en-GB">Work</c:calendar-description>` +
		`</prop><status>HTTP/1.1 200 OK</status></propstat></response></multistatus>`

	ms, err := parseMultistatus([]byte(body))
	if err != nil {
		t.Fatalf("parseMultistatus: %v", err)
	}
	resp := ms.responseForHref(t, "/dav/calendars/1/")

	comp := resp.assertPropStatus(t, calQN("comp"), http.StatusOK)
	if got := comp.attr("name"); got != "VEVENT" {
		t.Errorf(`attr("name") = %q under a default namespace, want %q: a default declaration does not reach attributes`, got, "VEVENT")
	}

	description := resp.assertPropStatus(t, calQN("calendar-description"), http.StatusOK)
	for _, a := range description.Attr {
		if a.Name.Local != "lang" {
			continue
		}
		if a.Name.Space != xmlNamespaceURI {
			t.Errorf("xml:lang resolved to namespace %q, want %q", a.Name.Space, xmlNamespaceURI)
		}
		if a.Value != "en-GB" {
			t.Errorf("xml:lang = %q, want %q", a.Value, "en-GB")
		}
		return
	}
	t.Error("xml:lang is absent from the decoded attributes")
}

// TestDecoderBindsTheXMLPrefixItself pins the encoding/xml behavior the
// PROPPATCH decoders and the dead-property fragment writer in xml_fragment_writer.go both
// read xml:lang through. Decoder.Token binds the "xml" prefix by specification
// rather than from the document, so an attribute written xml:lang arrives with
// the reserved namespace name resolved into Name.Space and never with the bare
// prefix, and one comparison against that namespace is the whole test for it.
//
// Reading tokens with RawToken, as the assertion helpers above do, is what hands
// back the prefix instead; a decode path built that way and compared against the
// resolved namespace alone would treat every xml:lang as absent, dropping the
// language of a property value on write and misplacing it on read.
func TestDecoderBindsTheXMLPrefixItself(t *testing.T) {
	tests := []struct {
		name string
		doc  string
	}{
		{"undeclared, as XML Namespaces §3 allows", `<meta xml:lang="en"/>`},
		{"declared to the namespace it is reserved for", `<meta xmlns:xml="` + xmlNamespaceURI + `" xml:lang="en"/>`},
		{"declared to another namespace, which §3 forbids", `<meta xmlns:xml="urn:not-the-xml-namespace" xml:lang="en"/>`},
		{"on an element name rather than an attribute", `<xml:meta xml:lang="en"/>`},
		{
			// A stored dead property is re-parsed as a standalone fragment, so
			// nothing the PROPPATCH request declared is in scope by then.
			name: "in a fragment re-parsed on its own, as a stored dead property is",
			doc:  `<stored-fragment><X:child xmlns:X="` + nsCalDAV + `" xml:lang="en">v</X:child></stored-fragment>`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var carrier xml.StartElement
			decoder := xml.NewDecoder(strings.NewReader(tt.doc))
			for carrier.Name.Local == "" {
				token, err := decoder.Token()
				if err != nil {
					t.Fatalf("no element in %s carries a lang attribute: %v", tt.doc, err)
				}
				start, isStart := token.(xml.StartElement)
				if !isStart {
					continue
				}
				for _, a := range start.Attr {
					if a.Name.Local == "lang" {
						carrier = start
					}
				}
			}
			for _, a := range carrier.Attr {
				if a.Name.Local != "lang" {
					continue
				}
				if a.Name.Space != xmlNamespaceURI {
					t.Errorf("xml:lang arrived in namespace %q, want %q", a.Name.Space, xmlNamespaceURI)
				}
			}
			if got := inScopeLang(carrier, ""); got != "en" {
				t.Errorf("inScopeLang = %q, want %q", got, "en")
			}
		})
	}
}

// TestAttrRequiresUnqualifiedName pins that a namespaced attribute does not
// answer a lookup for the unqualified one RFC 4791 §9.6.1 defines.
func TestAttrRequiresUnqualifiedName(t *testing.T) {
	el := davElement{
		Name: calQN("comp"),
		Attr: []xml.Attr{
			{Name: xml.Name{Space: nsCalDAV, Local: "name"}, Value: "VEVENT"},
			{Name: xml.Name{Space: "xmlns", Local: "cal"}, Value: nsCalDAV},
		},
	}
	if got := el.attr("name"); got != "" {
		t.Errorf("attr(\"name\") = %q for a namespaced cal:name attribute, want \"\"", got)
	}

	el.Attr = append(el.Attr, xml.Attr{Name: xml.Name{Local: "name"}, Value: "VTODO"})
	if got := el.attr("name"); got != "VTODO" {
		t.Errorf("attr(\"name\") = %q, want %q", got, "VTODO")
	}
}

func TestStatusCodeFromLineRequiresStatusLine(t *testing.T) {
	if got := statusCodeFromLine(t, "HTTP/1.1 404 Not Found"); got != http.StatusNotFound {
		t.Errorf("statusCodeFromLine = %d, want 404", got)
	}
	if got := statusCodeFromLine(t, "HTTP/1.1 424 Failed Dependency"); got != http.StatusFailedDependency {
		t.Errorf("statusCodeFromLine = %d, want 424", got)
	}
	// RFC 2616 §6.1: Reason-Phrase is *<TEXT>, so the empty phrase after the
	// second SP is well formed. Trimming the element's character data before
	// parsing would turn this into the "HTTP/1.1 200" case, which is not.
	if got := statusCodeFromLine(t, "HTTP/1.1 200 "); got != http.StatusOK {
		t.Errorf("statusCodeFromLine of an empty Reason-Phrase = %d, want 200", got)
	}
}

// TestParseStatusLineRejectsMalformedLines pins the negative half. Each line
// below carries the code an assertion would ask for, so a serialization that
// emitted one would satisfy every exact-status assertion in the suite unless
// the whole Status-Line is checked.
func TestParseStatusLineRejectsMalformedLines(t *testing.T) {
	tests := []struct {
		name string
		line string
	}{
		{"unparseable HTTP-Version", "HTTP/BOGUS 200 OK"},
		{"version without a slash", "HTTP1.1 200 OK"},
		{"no version at all", "200 OK"},
		{"zero-padded status code", "HTTP/1.1 0200 OK"},
		{"signed status code", "HTTP/1.1 +20 OK"},
		{"two-digit status code", "HTTP/1.1 20 OK"},
		{"non-numeric status code", "HTTP/1.1 2xx OK"},
		{"no Reason-Phrase separator", "HTTP/1.1 200"},
		{"empty", ""},
		// The separators are one SP each, so none of these is a Status-Line
		// however readable it looks.
		{"tab separators", "HTTP/1.1\t200\tOK"},
		{"repeated space before the code", "HTTP/1.1  200 OK"},
		{"leading whitespace", " HTTP/1.1 200 OK"},
		{"CR in the Reason-Phrase", "HTTP/1.1 200 OK\r\nX-Injected: 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if code, err := parseStatusLine(tt.line); err == nil {
				t.Errorf("parseStatusLine(%q) = %d, want an error", tt.line, code)
			}
		})
	}
}

// TestPropstatsWithStatusSeesEmptyPropstats pins what assertPropstatNames and
// assertNoPropstatWithStatus are built on. An empty DAV:propstat carries no
// property name, so a helper that only concatenated names across matching
// propstats could not tell one from no propstat at all, and "assert nothing is
// reported at 200" silently accepted a response reporting an empty 200.
func TestPropstatsWithStatusSeesEmptyPropstats(t *testing.T) {
	resp := davResponse{
		Hrefs: []string{"/dav/calendars/1/"},
		Propstats: []davPropstat{
			{Status: "HTTP/1.1 200 OK"},
			{Status: "HTTP/1.1 404 Not Found", Prop: davPropBag{Props: []davElement{{Name: davQN("getetag")}}}},
		},
	}
	if got := len(resp.propstatsWithStatus(t, http.StatusOK)); got != 1 {
		t.Errorf("propstatsWithStatus(200) found %d propstats, want the empty one", got)
	}
	if got := len(resp.propstatsWithStatus(t, http.StatusNotFound)); got != 1 {
		t.Errorf("propstatsWithStatus(404) found %d propstats, want 1", got)
	}
	if got := len(resp.propstatsWithStatus(t, http.StatusForbidden)); got != 0 {
		t.Errorf("propstatsWithStatus(403) found %d propstats, want 0", got)
	}
}

func TestAssertErrorConditionsDecodesCalDAVError(t *testing.T) {
	rr := httptest.NewRecorder()
	writeCalDAVError(rr, http.StatusConflict, "no-uid-conflict")
	assertErrorConditions(t, rr, http.StatusConflict, calQN("no-uid-conflict"))
}
