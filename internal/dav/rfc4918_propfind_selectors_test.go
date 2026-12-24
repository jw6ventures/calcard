package dav

import (
	"encoding/xml"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func propfindBody(content string) string {
	return `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:x">` + content + `</D:propfind>`
}

// RFC 4918 §14.20: a DAV:propfind holds DAV:propname, DAV:prop, or
// DAV:allprop with an optional DAV:include, and §9.1 answers any other body
// 400.
func TestPropfindRefusesABodyOutsideItsGrammar(t *testing.T) {
	for name, tc := range map[string]struct {
		body   string
		status int
	}{
		"no selector":              {propfindBody(""), http.StatusBadRequest},
		"only an unknown element":  {propfindBody("<X:prop/>"), http.StatusBadRequest},
		"prop and allprop":         {propfindBody("<D:prop><D:getetag/></D:prop><D:allprop/>"), http.StatusBadRequest},
		"prop and propname":        {propfindBody("<D:propname/><D:prop><D:getetag/></D:prop>"), http.StatusBadRequest},
		"allprop and propname":     {propfindBody("<D:allprop/><D:propname/>"), http.StatusBadRequest},
		"two props":                {propfindBody("<D:prop><D:getetag/></D:prop><D:prop><D:owner/></D:prop>"), http.StatusBadRequest},
		"include alone":            {propfindBody("<D:include><D:acl/></D:include>"), http.StatusBadRequest},
		"include with prop":        {propfindBody("<D:prop><D:getetag/></D:prop><D:include><D:acl/></D:include>"), http.StatusBadRequest},
		"include with propname":    {propfindBody("<D:propname/><D:include><D:acl/></D:include>"), http.StatusBadRequest},
		"another DAV root":         {`<D:propertyupdate xmlns:D="DAV:"><D:allprop/></D:propertyupdate>`, http.StatusBadRequest},
		"propfind in no namespace": {`<propfind xmlns:D="DAV:"><D:allprop/></propfind>`, http.StatusBadRequest},
		"text beside a selector":   {propfindBody("junk<D:allprop/>"), http.StatusBadRequest},
		"text after a selector":    {propfindBody("<D:prop><D:getetag/></D:prop>junk"), http.StatusBadRequest},
		"text in allprop":          {propfindBody("<D:allprop>junk</D:allprop>"), http.StatusBadRequest},
		"text in propname":         {propfindBody("<D:propname>junk</D:propname>"), http.StatusBadRequest},
		"no body":                  {"", http.StatusMultiStatus},
		"allprop":                  {propfindBody("<D:allprop/>"), http.StatusMultiStatus},
		"propname":                 {propfindBody("<D:propname/>"), http.StatusMultiStatus},
		"an empty prop":            {propfindBody("<D:prop/>"), http.StatusMultiStatus},
		"beside extensions":        {propfindBody("<X:hint><D:propname/></X:hint><D:allprop/><X:hint/>"), http.StatusMultiStatus},
		"text in an extension":     {propfindBody("<X:hint>text</X:hint><D:allprop><X:hint>text</X:hint></D:allprop>"), http.StatusMultiStatus},
		"formatting and comments":  {propfindBody("\r\n\t<!-- note --><D:allprop>\n  <!-- note -->\n</D:allprop>\n"), http.StatusMultiStatus},
	} {
		t.Run(name, func(t *testing.T) {
			rr := serveDirectAs(allowProbeServer(), &store.User{ID: 1}, "PROPFIND", "/dav/calendars/1/", "0", tc.body)
			if rr.Code != tc.status {
				t.Fatalf("PROPFIND = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
		})
	}
}

// RFC 4918 §9.1: DAV:include names the properties to answer beside those of
// DAV:allprop, which leaves out the ones defined outside RFC 4918. Each is
// answered once, wherever it falls.
func TestPropfindIncludeAnswersPropertiesAllpropLeavesOut(t *testing.T) {
	user := &store.User{ID: 1}
	serve := func(content string) davResponse {
		rr := serveDirectAs(allowProbeServer(), user, "PROPFIND", "/dav/calendars/1/", "0", propfindBody(content))
		return decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	}
	included := []xml.Name{calQN("max-resource-size"), calQN("supported-calendar-component-set")}
	plain := serve("<D:allprop/>")
	for _, name := range included {
		plain.assertPropAbsent(t, name)
	}

	resp := serve("<D:allprop/><D:include><C:max-resource-size/><C:supported-calendar-component-set/><D:displayname/><D:getetag/><X:unknown/><X:unknown/></D:include>")
	for _, name := range included {
		resp.assertPropStatus(t, name, http.StatusOK)
	}
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Cal")
	resp.assertPropstatNames(t, http.StatusNotFound, davQN("getetag"), qn("urn:x", "unknown"))
	_, counts := propertyOccurrences(resp)
	for name, count := range counts {
		if count != 1 {
			t.Errorf("%s answered %d times, want once", qnString(name), count)
		}
	}
	for _, name := range plain.propNames() {
		if counts[name] != 1 {
			t.Errorf("%s of DAV:allprop is missing beside DAV:include", qnString(name))
		}
	}
}

// The names of a DAV:include count toward the limit on requested properties,
// as those of a DAV:prop do.
func TestPropfindIncludeIsHeldToThePropertyLimit(t *testing.T) {
	cfg := &config.Config{}
	cfg.DAV.MaxRequestedProperties = 3
	user := &store.User{ID: 1}
	h := allowProbeServer()
	h.cfg = cfg
	names := customPropElements(4, 1)
	prop := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", propfindBody("<D:prop>"+names+"</D:prop>"))
	include := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", propfindBody("<D:allprop/><D:include>"+names+"</D:include>"))
	if include.Code == http.StatusMultiStatus || include.Code != prop.Code {
		t.Fatalf("PROPFIND past the limit = %d with DAV:include and %d with DAV:prop, want the same refusal", include.Code, prop.Code)
	}
}

// RFC 4918 §9.1 accounts for every requested property. Whatever the kind of
// resource, each row of the property table is answered in exactly one
// propstat, even by a resource built with none of its values.
func TestEveryTablePropertyIsAnsweredOnceForEveryKind(t *testing.T) {
	kinds := []propfindResourceKind{kindGenericCollection, kindPrincipal, kindCalendarCollection, kindAddressBookCollection, kindCalendarObject, kindAddressObject}
	var props strings.Builder
	for i := range propfindPropertyTable {
		name := propfindPropertyTable[i].qname()
		props.WriteString(`<` + name.Local + ` xmlns="` + name.Space + `"/>`)
	}
	for _, kind := range kinds {
		var request propfindRequest
		if err := safeUnmarshalXML([]byte(propfindBody("<D:prop>"+props.String()+"</D:prop>")), &request); err != nil {
			t.Fatal(err)
		}
		if got := len(request.selected().specs); got != len(propfindPropertyTable) {
			t.Fatalf("the request selects %d rows of %d", got, len(propfindPropertyTable))
		}
		built := response{Href: "/dav/x", Propstat: []propstat{{Status: httpStatusOK}}}
		encoded, err := xml.Marshal(newMultistatus([]response{filterPropfindResponseForKind(built, &request, kind)}, ""))
		if err != nil {
			t.Fatal(err)
		}
		for i := range propfindPropertyTable {
			local := propfindPropertyTable[i].emptyName.Local
			if n := strings.Count(string(encoded), "<"+local+">") + strings.Count(string(encoded), "<"+local+" "); n != 1 {
				t.Errorf("kind %d answers %s %d times, want once", kind, local, n)
			}
		}
	}
}

// The properties a live resource may lack are answered 404 rather than left
// out: cs:read-only on a calendar the requester may write to, and what a
// lock-null member has no value for.
func TestPropfindAccountsForPropertiesAResourceLacks(t *testing.T) {
	const props = `<D:getlastmodified/><D:getetag/><D:owner/><D:supported-report-set/><D:lockdiscovery/><CS:read-only xmlns:CS="http://calendarserver.org/ns/"/><X:none/>`
	user := &store.User{ID: 1}
	h := allowProbeServer()
	if rr := serveDirectAs(h, user, "LOCK", "/dav/calendars/1/pending.ics", "0", exclusiveWriteLockBody); rr.Code != http.StatusCreated {
		t.Fatalf("LOCK = %d, want 201: %s", rr.Code, rr.Body.String())
	}
	ms := decodeMultistatus(t, serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "1", propfindBody("<D:prop>"+props+"</D:prop>")))
	ms.assertHrefs(t, "/dav/calendars/1/", "/dav/calendars/1/event.ics", "/dav/calendars/1/pending.ics")
	for _, resp := range ms.Responses {
		if _, counts := propertyOccurrences(resp); len(counts) != 7 {
			t.Errorf("%v answers %d of the 7 requested properties", resp.Hrefs, len(counts))
		} else {
			for name, count := range counts {
				if count != 1 {
					t.Errorf("%v answers %s %d times, want once", resp.Hrefs, qnString(name), count)
				}
			}
		}
	}
	ms.responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, qn("http://calendarserver.org/ns/", "read-only"), http.StatusNotFound)
}

// RFC 4918 §15.7: DAV:getlastmodified is the Last-Modified a GET of the
// resource answers, defined exactly where GET sends one.
func TestPropfindGetLastModifiedMatchesGET(t *testing.T) {
	user := &store.User{ID: 1}
	h := allowProbeServer()
	h.store.Events.(*fakeEventRepo).events["1:event"].LastModified = limitsFixtureModified
	h.store.Contacts.(*fakeContactRepo).contacts["5:alice"].LastModified = limitsFixtureModified
	body := propfindSelectorBody("<D:getlastmodified/>")
	for _, target := range []string{"/dav/calendars/1/event.ics", "/dav/addressbooks/5/alice.vcf"} {
		header := serveDirectAs(h, user, http.MethodGet, target, "", "").Header().Get("Last-Modified")
		if header == "" {
			t.Fatalf("GET %s sends no Last-Modified", target)
		}
		decodeMultistatus(t, serveDirectAs(h, user, "PROPFIND", target, "0", body)).
			responseForHref(t, target).assertPropValue(t, davQN("getlastmodified"), http.StatusOK, header)
	}
	decodeMultistatus(t, serveDirectAs(h, user, "PROPFIND", "/dav/calendars/1/", "0", body)).
		responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, davQN("getlastmodified"), http.StatusNotFound)
}

// A collection answers at its name as at its ID, so both list the same
// members, lock-null ones among them (RFC 4918 §9.10.4), below the URL
// requested.
func TestLockNullMembersAreListedAtEveryCollectionURL(t *testing.T) {
	h, user := memberIdentityServer()
	h.store.Locks = &fakeLockRepo{}
	for _, target := range []string{"/dav/calendars/1/pending.ics", "/dav/addressbooks/5/pending.vcf"} {
		if rr := serveDirectAs(h, user, "LOCK", target, "0", exclusiveWriteLockBody); rr.Code != http.StatusCreated {
			t.Fatalf("LOCK %s = %d, want 201: %s", target, rr.Code, rr.Body.String())
		}
	}
	for _, tc := range []struct{ byID, byName string }{
		{"/dav/calendars/1/", "/dav/calendars/work/"},
		{"/dav/addressbooks/5/", "/dav/addressbooks/Contacts/"},
	} {
		members := func(collection string) string {
			var names []string
			for _, href := range listedHrefs(t, h, user, collection) {
				if name, below := strings.CutPrefix(href, collection); below && name != "" {
					names = append(names, name)
				}
			}
			return strings.Join(names, " ")
		}
		byID, byName := members(tc.byID), members(tc.byName)
		if !strings.Contains(byID, "pending") || byID != byName {
			t.Errorf("%s lists %q and %s lists %q, want the same members", tc.byID, byID, tc.byName, byName)
		}
	}
}
