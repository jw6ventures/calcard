package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// customPropertyPatch is a PROPPATCH body setting <X:meta> to value, with
// attrs on its root element.
func customPropertyPatch(attrs, value string) string {
	return `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"` + attrs + `><D:set><D:prop><X:meta>` + value + `</X:meta></D:prop></D:set></D:propertyupdate>`
}

func storedCustomValue(dead *fakeDeadPropertyRepo) (string, bool) {
	property, ok := dead.properties["/dav/calendars/1/event"]["urn:x\x00meta"]
	return property.InnerXML, ok
}

// XML the decoder lets through but a conforming parser rejects is refused
// before it is stored, where it would break every later answer carrying it.
func TestPropertyBodiesRefuseXMLAConformingParserRejects(t *testing.T) {
	const xmlNS = "http://www.w3.org/XML/1998/namespace"
	values := map[string]string{
		"XML declaration":                       `<p xmlns="urn:x"><?xml version="1.0"?></p>`,
		"XML declaration at the top level":      `<?xml version="1.0"?>`,
		"processing instruction":                `<p><?php echo 1 ?></p>`,
		"DOCTYPE":                               `<p><!DOCTYPE p></p>`,
		"entity declaration":                    `<!ENTITY a "b">`,
		"attribute twice":                       `<a k="1" k="2"/>`,
		"attribute twice under two prefixes":    `<a xmlns:p="urn:p" xmlns:q="urn:p" p:k="1" q:k="2"/>`,
		"prefix declared twice":                 `<p:a xmlns:p="urn:p" xmlns:p="urn:q"/>`,
		"default namespace declared twice":      `<a xmlns="urn:p" xmlns="urn:p"/>`,
		"element name with an empty prefix":     `<:a/>`,
		"element name with an empty local part": `<a:/>`,
		"element local part starting a digit":   `<X:1a/>`,
		"attribute name with an empty prefix":   `<a :k="1"/>`,
		"attribute local part starting a digit": `<a X:1k="1"/>`,
		"prefix starting a digit":               `<a xmlns:1p="urn:p"/>`,
		"xml prefix rebound":                    `<a xmlns:xml="urn:p"/>`,
		"xmlns prefix declared":                 `<a xmlns:xmlns="urn:p"/>`,
		"xml namespace under another prefix":    `<a xmlns:p="` + xmlNS + `"/>`,
		"xml namespace as the default":          `<a xmlns="` + xmlNS + `"/>`,
		"xmlns namespace declared":              `<a xmlns:p="http://www.w3.org/2000/xmlns/"/>`,
		"prefix undeclared":                     `<a xmlns:X=""/>`,
		"element in the xmlns prefix":           `<xmlns:a/>`,
		"unbound element prefix":                `<nope:a/>`,
		"unbound attribute prefix":              `<a nope:k="1"/>`,
		"control character in a comment":        "<a><!--\x01--></a>",
		"invalid UTF-8 in a comment":            "<!--\xff-->",
	}
	bodies := map[string]string{}
	for name, value := range values {
		bodies[name] = customPropertyPatch("", value)
	}
	patch := func(property string) string {
		return `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop>` + property + `</D:prop></D:set></D:propertyupdate>`
	}
	bodies["property name with an empty prefix"] = patch(`<:meta/>`)
	bodies["property in the xml namespace"] = patch(`<xml:meta/>`)
	bodies["property element carrying an attribute twice"] = patch(`<X:meta k="1" k="2"/>`)
	bodies["reserved prefix rebound around the value"] = customPropertyPatch(` xmlns:xml="urn:p"`, `v`)

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			dead := &fakeDeadPropertyRepo{}
			h, user := proppatchDeadPropertyServer(dead)
			if rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "", body); rr.Code != http.StatusBadRequest {
				t.Errorf("PROPPATCH = %d, want 400: %s", rr.Code, rr.Body.String())
			}
			if len(dead.properties["/dav/calendars/1/event"]) != 0 {
				t.Errorf("refused PROPPATCH stored %v", dead.properties)
			}

			mkcalendar := strings.NewReplacer(
				"<D:propertyupdate ", `<C:mkcalendar xmlns:C="urn:ietf:params:xml:ns:caldav" `,
				"</D:propertyupdate>", "</C:mkcalendar>").Replace(body)
			if rr := serveDirectAs(h, user, "MKCALENDAR", "/dav/calendars/team/", "", mkcalendar); rr.Code != http.StatusBadRequest {
				t.Errorf("MKCALENDAR = %d, want 400: %s", rr.Code, rr.Body.String())
			}

			mkcol := strings.ReplaceAll(body, "D:propertyupdate", "D:mkcol")
			if books, status, _ := serveMkcol(mkcol); status != http.StatusBadRequest || len(books.books) != 0 {
				t.Errorf("MKCOL = %d with %d books created, want 400 and none", status, len(books.books))
			}
		})
	}
}

// Rows stored before values were checked are repaired or answered empty, so
// that none fails or malforms the listing its resource appears in. The answer
// is read with parseDAVDocument, which holds it to the constraints
// encoding/xml does not enforce.
func TestPropfindToleratesStoredXMLAConformingParserRejects(t *testing.T) {
	meta := func(children ...davElement) davElement {
		return davElement{Name: qn("urn:x", "meta"), Children: children}
	}
	p := davElement{Name: qn("urn:x", "p"), Text: "v"}
	manyDeclarations := strings.Builder{}
	for i := range 1000 {
		fmt.Fprintf(&manyDeclarations, ` xmlns:p%d="urn:p"`, i)
	}
	tests := []struct {
		name, stored string
		want         davElement
	}{
		{"XML declaration", `<p xmlns="urn:x"><?xml version="1.0"?>v</p>`, meta(p)},
		{"unsupported XML declaration", `<p xmlns="urn:x"><?xml version="2.0"?>v</p>`, meta()},
		{"processing instruction", `<?php echo ?><p xmlns="urn:x">v</p>`, meta(p)},
		{"DOCTYPE", `<p xmlns="urn:x"><!DOCTYPE p>v</p>`, meta(p)},
		{"attribute twice", `<p xmlns="urn:x" k="1" k="2">v</p>`, meta(davElement{Name: p.Name, Text: "v", Attr: attrsOf("", "k", "1")})},
		{"attribute name with an empty prefix", `<p xmlns="urn:x" :k="1">v</p>`, meta(p)},
		{"element name with an empty prefix", `<:p>v</:p>`, meta()},
		{"xml prefix rebound", `<p xmlns="urn:x" xmlns:xml="urn:p">v</p>`, meta(p)},
		{"prefix undeclared", `<p xmlns="urn:x" xmlns:q="">v</p>`, meta(p)},
		{"control character in a comment", "<p xmlns=\"urn:x\"><!--\x01-->v</p>", meta(p)},
		{"unbound prefixes", `<nope:p other:k="1">v</nope:p>`, meta(davElement{Name: qn("nope", "p"), Text: "v", Attr: attrsOf("other", "k", "1")})},
		{"xml namespace on an element", `<xml:p>v</xml:p>`, meta(davElement{Name: qn(xmlNamespaceURI, "p"), Text: "v"})},
		{"element never closed", `<p xmlns="urn:x">v`, meta()},
		{"value closing its own wrapper", `</dead-property><p/><dead-property>`, meta()},
		{"not XML", `a < b & c`, meta()},
		{"declarations past the limit", `<p` + manyDeclarations.String() + `/>`, meta()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
				"/dav/calendars/1": {
					"urn:x\x00meta": {ResourcePath: "/dav/calendars/1", NamespaceURI: "urn:x", LocalName: "meta", InnerXML: tt.stored},
					"urn:x\x00good": {ResourcePath: "/dav/calendars/1", NamespaceURI: "urn:x", LocalName: "good", InnerXML: "kept"},
					"urn:x\x00:bad": {ResourcePath: "/dav/calendars/1", NamespaceURI: "urn:x", LocalName: ":bad", InnerXML: "name"},
				},
			}}
			calendar := store.Calendar{ID: 1, UserID: 1, Name: "Work"}
			h := NewDavServer(Options{Store: &store.Store{
				Calendars: &fakeCalendarRepo{
					calendars:  map[int64]*store.Calendar{1: &calendar},
					accessible: []store.CalendarAccess{{Calendar: calendar, Editor: true}},
				},
				Events:         &fakeEventRepo{events: map[string]*store.Event{}},
				DeadProperties: dead,
			}})
			user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
			for _, body := range []string{"", propnameBody} {
				rr := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/", "1", body)
				calendar := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
				if body == propnameBody {
					calendar.assertPropStatus(t, qn("urn:x", "meta"), http.StatusOK)
					continue
				}
				calendar.assertPropValue(t, qn("urn:x", "good"), http.StatusOK, "kept")
				assertDeadPropertyTree(t, calendar.assertPropStatus(t, qn("urn:x", "meta"), http.StatusOK), tt.want)
			}
		})
	}
}

func attrsOf(space, local, value string) []xml.Attr {
	return []xml.Attr{{Name: qn(space, local), Value: value}}
}

// A stored value declares the bindings of the request around it that it uses
// -- in names, or in content that may hold a QName -- and no others.
func TestStoredValueDeclaresOnlyTheNamespacesItUses(t *testing.T) {
	const outer = ` xmlns="urn:default" xmlns:a="urn:a" xmlns:b="urn:b" xmlns:unused="urn:unused"`
	tests := []struct{ name, value, want string }{
		{"none", `<e xmlns=""/>`, `<e></e>`},
		{"element name", `<a:e/>`, `<a:e xmlns:a="urn:a"></a:e>`},
		{"default namespace", `<e/>`, `<e xmlns="urn:default"></e>`},
		{"attribute name", `<a:e b:k=""/>`, `<a:e xmlns:a="urn:a" xmlns:b="urn:b" b:k=""></a:e>`},
		{"descendant", `<a:e><b:f/></a:e>`, `<a:e xmlns:a="urn:a" xmlns:b="urn:b"><b:f></b:f></a:e>`},
		{"QName in text", `<a:e>b:type</a:e>`, `<a:e xmlns="urn:default" xmlns:a="urn:a" xmlns:b="urn:b">b:type</a:e>`},
		{"QNames in an XPath attribute", `<a:e path="/x[1-b:k]"/>`, `<a:e xmlns="urn:default" xmlns:a="urn:a" xmlns:b="urn:b" path="/x[1-b:k]"></a:e>`},
		{"each top-level element its own", `<a:e/><b:e/>`, `<a:e xmlns:a="urn:a"></a:e><b:e xmlns:b="urn:b"></b:e>`},
		{"shadowed prefix", `<a:e><a:f xmlns:a="urn:other">a:t</a:f></a:e>`, `<a:e xmlns="urn:default" xmlns:a="urn:a"><a:f xmlns:a="urn:other">a:t</a:f></a:e>`},
		{"shadow ending with its element", `<b:e><b:f xmlns:a="urn:b" xmlns:b="urn:a"/><a:g/></b:e>`,
			`<b:e xmlns:a="urn:a" xmlns:b="urn:b"><b:f xmlns:a="urn:b" xmlns:b="urn:a"></b:f><a:g></a:g></b:e>`},
		{"element of the property's own name", `<X:meta><X:meta>v</X:meta></X:meta><a:e/>`,
			`<X:meta xmlns:X="urn:x" xmlns="urn:default"><X:meta>v</X:meta></X:meta><a:e xmlns:a="urn:a"></a:e>`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dead := &fakeDeadPropertyRepo{}
			h, user := proppatchDeadPropertyServer(dead)
			rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "", customPropertyPatch(outer, tt.value))
			decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics").assertPropStatus(t, qn("urn:x", "meta"), http.StatusOK)
			if got, _ := storedCustomValue(dead); got != tt.want {
				t.Errorf("stored\n  %s\nwant\n  %s", got, tt.want)
			}
		})
	}
}

// A small body cannot make the server write out, or work through, its
// namespace declarations once for every element.
func TestProppatchBoundsNamespaceExpansion(t *testing.T) {
	declarations := func(count, uriBytes int) string {
		var b strings.Builder
		for i := range count {
			fmt.Fprintf(&b, ` xmlns:p%d="urn:%0*d"`, i, uriBytes, i)
		}
		return b.String()
	}
	var everyPrefix strings.Builder
	for i := range 200 {
		fmt.Fprintf(&everyPrefix, "p%d: ", i)
	}
	tests := []struct {
		name, body string
		wantStatus int
		maxAlloc   uint64
	}{
		{"unused declarations on the root", customPropertyPatch(declarations(1000, 4), strings.Repeat("<a/>", 4000)), http.StatusInsufficientStorage, 8 << 20},
		{"unused declarations on the property", `<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><meta` + declarations(1000, 4) + `>` + strings.Repeat("<a/>", 4000) + `</meta></D:prop></D:set></D:propertyupdate>`, http.StatusInsufficientStorage, 8 << 20},
		{"declarations nested past the limit", customPropertyPatch("", `<a`+declarations(200, 4)+`><a`+declarations(200, 4)+`/></a>`), http.StatusInsufficientStorage, 8 << 20},
		{"unused declarations within the limit", customPropertyPatch(declarations(200, 900), strings.Repeat("<a/>", 4000)), http.StatusMultiStatus, 16 << 20},
		{"used declarations", customPropertyPatch(declarations(200, 900), strings.Repeat("<a>"+everyPrefix.String()+"</a>", 1000)), http.StatusInsufficientStorage, 64 << 20},
		{"used declarations over many properties", `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"` + declarations(200, 900) + `><D:set><D:prop>` +
			strings.Repeat("<X:meta><a>"+everyPrefix.String()+"</a></X:meta>", 1000) + `</D:prop></D:set></D:propertyupdate>`, http.StatusInsufficientStorage, 64 << 20},
		{"namespace too long", customPropertyPatch(` xmlns:p="urn:`+strings.Repeat("n", maxXMLNamespaceBytes)+`"`, strings.Repeat("<p:a/>", 4000)), http.StatusInsufficientStorage, 8 << 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dead := &fakeDeadPropertyRepo{}
			h, user := proppatchDeadPropertyServer(dead)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "", tt.body)
			runtime.ReadMemStats(&after)
			if rr.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d: %.300s", rr.Code, tt.wantStatus, rr.Body.String())
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > tt.maxAlloc {
				t.Errorf("a %d-octet body allocated %d octets, want at most %d", len(tt.body), allocated, tt.maxAlloc)
			}
			if _, stored := storedCustomValue(dead); stored != (tt.wantStatus == http.StatusMultiStatus) {
				t.Errorf("stored = %v with status %d", stored, rr.Code)
			}
		})
	}
}

// Decoding a body stops once its request ends.
func TestPropertyBodyDecodingStopsWithItsRequest(t *testing.T) {
	body := []byte(customPropertyPatch("", strings.Repeat("<a/>", 100_000)))
	ctx, cancel := context.WithCancel(t.Context())
	reads := 0
	reader := contextReader{ctx: ctx, reader: readerFunc(func(p []byte) (int, error) {
		if reads++; reads == 3 {
			cancel()
		}
		n := copy(p, body)
		body = body[n:]
		return n, nil
	})}
	if err := unmarshalXMLFrom(reader, &proppatchRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("decode error = %v, want context.Canceled", err)
	}
	if reads != 3 {
		t.Fatalf("body read %d times, want it to stop at the third", reads)
	}

	h, user := proppatchDeadPropertyServer(&fakeDeadPropertyRepo{})
	for _, tt := range []struct {
		err  error
		want int
	}{{context.Canceled, statusClientClosedRequest}, {context.DeadlineExceeded, http.StatusServiceUnavailable}} {
		rr := serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.writePropertyBodyError(w, r, fmt.Errorf("decode: %w", tt.err), "invalid body")
		}), user, newDAVRequest("PROPPATCH", "/dav/calendars/1/", nil, nil))
		if rr.Code != tt.want {
			t.Errorf("status for %v = %d, want %d", tt.err, rr.Code, tt.want)
		}
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestXMLNamespaceScopeRestoresShadowedBindings(t *testing.T) {
	scope := newXMLNamespaceScope()
	push := func(prefix, uri string) {
		t.Helper()
		if err := scope.push(xmlNamespaceBinding{prefix: prefix, uri: uri}); err != nil {
			t.Fatal(err)
		}
	}
	prefixes := func() []string {
		var found []string
		for _, uri := range []string{"urn:1", "urn:2"} {
			prefix, _ := scope.prefixFor(uri)
			found = append(found, prefix)
		}
		return append(found, scope.defaultURI())
	}
	check := func(want ...string) {
		t.Helper()
		if got := prefixes(); !slices.Equal(got, want) {
			t.Fatalf("prefixes for urn:1, urn:2 and default = %q, want %q", got, want)
		}
	}
	push("a", "urn:1")
	push("b", "urn:1")
	check("b", "", "")
	outer := len(scope.bindings)
	push("b", "urn:2")
	push("", "urn:1")
	check("a", "b", "urn:1")
	inner := len(scope.bindings)
	push("a", "urn:2")
	push("", "")
	check("", "a", "")
	scope.popTo(inner)
	check("a", "b", "urn:1")
	scope.popTo(outer)
	check("b", "", "")
	scope.popTo(0)
	if len(scope.current) != 0 || len(scope.byURI) != 0 {
		t.Fatalf("emptied scope still holds %v and %v", scope.current, scope.byURI)
	}
}

// Bindings hidden by an inner declaration of their prefix leave the lookup
// index, so a name resolves in the same work however many there are, and come
// back in their order once that declaration goes out of scope.
func TestXMLNamespaceScopeIndexesOnlyBindingsInForce(t *testing.T) {
	const hidden = 120
	scope := newXMLNamespaceScope()
	push := func(prefix, uri string) {
		t.Helper()
		if err := scope.push(xmlNamespaceBinding{prefix: prefix, uri: uri}); err != nil {
			t.Fatal(err)
		}
	}
	push("z", "urn:u")
	for i := range hidden {
		push(fmt.Sprintf("p%d", i), "urn:u")
	}
	before := slices.Clone(scope.byURI["urn:u"])
	outer := len(scope.bindings)
	for i := range hidden {
		push(fmt.Sprintf("p%d", (i*7)%hidden), "urn:v")
	}
	if got := scope.byURI["urn:u"]; len(got) != 1 {
		t.Fatalf("%d bindings of urn:u indexed with one in force", len(got))
	}
	if prefix, _ := scope.prefixFor("urn:u"); prefix != "z" {
		t.Fatalf("prefix for urn:u = %q, want z", prefix)
	}
	scope.popTo(outer)
	if got := scope.byURI["urn:u"]; !slices.Equal(got, before) {
		t.Fatalf("restored index = %v, want %v", got, before)
	}
}

// A property stored before names were checked can be removed under the name
// it has, and the answer leaves that name out rather than repeat it.
func TestProppatchRemovesAPropertyStoredUnderAnInvalidName(t *testing.T) {
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/1/event": {
			"\x00:bad": {ResourcePath: "/dav/calendars/1/event", LocalName: ":bad", InnerXML: "v"},
			"http://www.w3.org/XML/1998/namespace\x00reserved": {ResourcePath: "/dav/calendars/1/event", NamespaceURI: xmlNamespaceURI, LocalName: "reserved", InnerXML: "v"},
			"urn:x\x00good": {ResourcePath: "/dav/calendars/1/event", NamespaceURI: "urn:x", LocalName: "good", InnerXML: "v"},
		},
	}}
	h, user := proppatchDeadPropertyServer(dead)
	rr := serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "",
		`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:remove><D:prop><:bad/><xml:reserved/><X:good/></D:prop></D:remove></D:propertyupdate>`)
	decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics").assertPropstatNames(t, http.StatusOK, qn("urn:x", "good"))
	if left := dead.properties["/dav/calendars/1/event"]; len(left) != 0 {
		t.Fatalf("properties left after removal: %v", left)
	}

	// Removed beside a property that is refused, and removed alone.
	rr = serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "",
		`<D:propertyupdate xmlns:D="DAV:"><D:remove><D:prop><:bad/><D:getetag/></D:prop></D:remove></D:propertyupdate>`)
	response := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics")
	response.assertPropstatNames(t, http.StatusForbidden, davQN("getetag"))
	response.assertPropstatNames(t, http.StatusFailedDependency)
	rr = serveDirectAs(h, user, "PROPPATCH", "/dav/calendars/1/event.ics", "",
		`<D:propertyupdate xmlns:D="DAV:"><D:remove><D:prop><:bad/></D:prop></D:remove></D:propertyupdate>`)
	decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics").assertPropstatNames(t, http.StatusOK)
}
