package dav

import (
	"encoding/xml"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// principalSearchServer serves four users and calendar 5 of user 1. User 1 may
// read its own principal and, through that principal's ACL, user 3's; users 2
// and 4 have granted it nothing.
func principalSearchServer() *DavServer {
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Work"}
	return NewDavServer(Options{Store: &store.Store{
		Users: &aclReportUserRepo{users: map[int64]store.User{
			1: {ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"},
			2: {ID: 2, PrimaryEmail: "alice@example.com", FullName: "Alice Adams"},
			3: {ID: 3, PrimaryEmail: "malik@example.net", FullName: "Malik Ali"},
			4: {ID: 4, PrimaryEmail: "bob@example.com", FullName: "Bob Brown"},
		}},
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:    &fakeEventRepo{events: map[string]*store.Event{}},
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/principals/3", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
		}},
	}})
}

// propertySearch is one DAV:property-search over the properties props names,
// given as prefixed elements bound by principalSearchBody.
func propertySearch(match string, props ...string) string {
	return `<D:property-search><D:prop>` + strings.Join(props, "") + `</D:prop><D:match>` + match + `</D:match></D:property-search>`
}

func principalSearchBody(attributes string, searches ...string) string {
	return `<D:principal-property-search xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:CS="http://calendarserver.org/ns/"` + attributes + `>` +
		strings.Join(searches, "") + `<D:prop><D:displayname/></D:prop></D:principal-property-search>`
}

// RFC 3744 section 9.4 ANDs the property-search elements and the properties
// within each, and a property the server does not search matches nothing.
// test="anyof", from the calendarserver principal-property-search extension
// that Apple's directory search sends, ORs the property-search elements
// instead. Only principals the requester may read are searched, so a search
// cannot enumerate the names and addresses of other users.
func TestPrincipalPropertySearchMatching(t *testing.T) {
	tests := []struct {
		name, body string
		want       []string
	}{
		{"a readable principal by displayname", principalSearchBody("", propertySearch("ali", "<D:displayname/>")), []string{"/dav/principals/3/"}},
		{"unreadable principals are not searched", principalSearchBody("", propertySearch("o", "<D:displayname/>")), []string{"/dav/principals/1/"}},
		{"property-searches are ANDed", principalSearchBody("", propertySearch("mal", "<D:displayname/>"), propertySearch("owner", "<D:displayname/>")), nil},
		{"properties in one prop are ANDed", principalSearchBody("", propertySearch("net", "<D:displayname/>", "<CS:email-address-set/>")), nil},
		{"an unsearchable property matches nothing", principalSearchBody("", propertySearch("o", "<D:getetag/>")), nil},
		{"email-address-set is searchable", principalSearchBody("", propertySearch("EXAMPLE.NET", "<CS:email-address-set/>")), []string{"/dav/principals/3/"}},
		{"calendar-user-address-set matches the mailto address", principalSearchBody("", propertySearch("mailto:owner@", "<C:calendar-user-address-set/>")), []string{"/dav/principals/1/"}},
		{"anyof ORs the property-searches", principalSearchBody(` test="anyof"`, propertySearch("mal", "<D:displayname/>"), propertySearch("owner@", "<CS:email-address-set/>")), []string{"/dav/principals/1/", "/dav/principals/3/"}},
		{"allof is the default spelled out", principalSearchBody(` test="allof"`, propertySearch("mal", "<D:displayname/>"), propertySearch("owner@", "<CS:email-address-set/>")), nil},
		{"anyof over unsearchable properties", principalSearchBody(` test="anyof"`, propertySearch("ali", "<CS:first-name/>"), propertySearch("ali", "<CS:last-name/>")), nil},
		{"the match string is not trimmed", principalSearchBody("", propertySearch("ali ", "<D:displayname/>")), nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalSearchServer(), &store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"}, "REPORT", "/dav/principals/", "0", tc.body)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			assertStrictMultistatus(t, rr.Body.Bytes(), []xml.Name{davQN("displayname")})
			decodeMultistatus(t, rr).assertHrefs(t, tc.want...)
		})
	}
}

// RFC 3744 section 9.4 searches the members of the Request-URI, at any
// depth, unless apply-to-principal-collection-set sends the search to the
// principal collections. The report is advertised on every resource, so a
// Request-URI without principal members answers an empty multistatus rather
// than refusing the request, and one that is not there answers 404.
func TestPrincipalPropertySearchScopeFollowsTheRequestURI(t *testing.T) {
	search := propertySearch("ali", "<D:displayname/>")
	applyTo := `<D:principal-property-search xmlns:D="DAV:">` + search + `<D:apply-to-principal-collection-set/></D:principal-property-search>`
	tests := []struct {
		name, target, body string
		status             int
		want               []string
	}{
		{"the DAV root holds the principals", "/dav/", principalSearchBody("", search), http.StatusMultiStatus, []string{"/dav/principals/3/"}},
		{"a calendar home holds none", "/dav/calendars/", principalSearchBody("", search), http.StatusMultiStatus, nil},
		{"a calendar holds none", "/dav/calendars/5/", principalSearchBody("", search), http.StatusMultiStatus, nil},
		{"a principal has no members", "/dav/principals/1/", principalSearchBody("", search), http.StatusMultiStatus, nil},
		{"apply-to from a calendar searches the principals", "/dav/calendars/5/", applyTo, http.StatusMultiStatus, []string{"/dav/principals/3/"}},
		{"a missing calendar", "/dav/calendars/99/", principalSearchBody("", search), http.StatusNotFound, nil},
		{"apply-to from a missing calendar", "/dav/calendars/99/", applyTo, http.StatusNotFound, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalSearchServer(), &store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"}, "REPORT", tc.target, "", tc.body)
			if rr.Code != tc.status {
				t.Fatalf("REPORT %s = %d, want %d: %s", tc.target, rr.Code, tc.status, rr.Body.String())
			}
			if tc.status == http.StatusMultiStatus {
				assertStrictMultistatus(t, rr.Body.Bytes(), nil)
				decodeMultistatus(t, rr).assertHrefs(t, tc.want...)
			}
		})
	}
}

// RFC 3744 section 9.5 lists exactly the properties principal-property-search
// searches, and RFC 3253 section 3.6 refuses a report a resource does not
// support with DAV:supported-report: the report is defined only on the
// principal collection.
func TestPrincipalSearchPropertySetListsTheSearchableProperties(t *testing.T) {
	const body = `<D:principal-search-property-set xmlns:D="DAV:"/>`
	user := &store.User{ID: 1, FullName: "Owner"}
	rr := serveDirectAs(principalSearchServer(), user, "REPORT", "/dav/principals/", "", body)
	if rr.Code != http.StatusOK {
		t.Fatalf("REPORT = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	root, err := parseRootElement(rr.Body.Bytes(), davQN("principal-search-property-set"))
	if err != nil {
		t.Fatalf("decode: %v; body: %s", err, rr.Body.String())
	}
	var listed []xml.Name
	for _, property := range root.Children {
		prop := property.child(t, davQN("prop"))
		if len(prop.Children) != 1 {
			t.Fatalf("principal-search-property names %s, want one property each", qnList(prop.childNames()))
		}
		listed = append(listed, prop.Children[0].Name)
		if lang := xmlLangOf(property.child(t, davQN("description"))); lang != "en" {
			t.Errorf("description xml:lang = %q, want en", lang)
		}
	}
	want := []xml.Name{davQN("displayname"), qn("http://calendarserver.org/ns/", "email-address-set"), calQN("calendar-user-address-set")}
	if qnList(listed) != qnList(want) {
		t.Errorf("searchable properties = %s, want %s", qnList(listed), qnList(want))
	}

	for _, target := range []string{"/dav/calendars/", "/dav/calendars/5/", "/dav/principals/1/"} {
		assertErrorConditions(t, serveDirectAs(principalSearchServer(), user, "REPORT", target, "", body), http.StatusForbidden, davQN("supported-report"))
	}
}

// RFC 3253 §3.1.5: DAV:supported-report-set lists the reports a resource
// supports, so the principal collection and a principal serve each report they
// list and refuse each they do not.
func TestPrincipalsServeTheReportsTheyList(t *testing.T) {
	bodies := map[string]string{
		"acl-principal-prop-set":        `<D:acl-principal-prop-set xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:acl-principal-prop-set>`,
		"expand-property":               `<D:expand-property xmlns:D="DAV:"><D:property name="displayname"/></D:expand-property>`,
		"principal-match":               `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`,
		"principal-property-search":     principalSearchBody("", propertySearch("o", "<D:displayname/>")),
		"principal-search-property-set": `<D:principal-search-property-set xmlns:D="DAV:"/>`,
		"sync-collection":               `<D:sync-collection xmlns:D="DAV:"><D:sync-token/><D:sync-level>1</D:sync-level><D:prop><D:getetag/></D:prop></D:sync-collection>`,
	}
	user := &store.User{ID: 1, FullName: "Owner"}
	for _, target := range []string{"/dav/principals/", "/dav/principals/1/", "/dav/principals/3/"} {
		propfind := serveDirectAs(principalSearchServer(), user, "PROPFIND", target, "0", propfindSelectorBody("<D:supported-report-set/>"))
		listed := decodeMultistatus(t, propfind).responseForHref(t, target).supportedReports(t)
		if !slices.Contains(listed, davQN("expand-property")) {
			t.Errorf("%s does not list DAV:expand-property", target)
		}
		for _, name := range listed {
			if _, known := bodies[name.Local]; !known {
				t.Errorf("%s lists %s, which this test does not send", target, qnString(name))
			}
		}
		for report, body := range bodies {
			rr := serveDirectAs(principalSearchServer(), user, "REPORT", target, "0", body)
			// A report refused for want of a privilege is supported all the same.
			served := rr.Code == http.StatusOK || rr.Code == http.StatusMultiStatus || strings.Contains(rr.Body.String(), "need-privileges")
			if served != slices.Contains(listed, davQN(report)) {
				t.Errorf("%s of %s = %d, listed: %t: %s", report, target, rr.Code, !served, rr.Body.String())
			}
		}
	}
}

// A principal a search lists is one the requester may read, so PROPFIND of
// its href answers it, still naming the requester as the current user (RFC
// 5397 §3); one the search withholds is answered as absent.
func TestSearchedPrincipalHrefsAreReadable(t *testing.T) {
	user := &store.User{ID: 1, FullName: "Owner"}
	h := principalSearchServer()
	search := serveDirectAs(h, user, "REPORT", "/dav/principals/", "", principalSearchBody(` test="anyof"`, propertySearch("ali", "<D:displayname/>"), propertySearch("o", "<D:displayname/>")))
	hrefs := decodeMultistatus(t, search).hrefs()
	if want := []string{"/dav/principals/1/", "/dav/principals/3/"}; !slices.Equal(hrefs, want) {
		t.Fatalf("search lists %v, want %v", hrefs, want)
	}
	for _, href := range hrefs {
		rr := serveDirectAs(h, user, "PROPFIND", href, "0", propfindSelectorBody("<D:displayname/><D:principal-URL/><D:current-user-principal/>"))
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("PROPFIND %s = %d, want 207: %s", href, rr.Code, rr.Body.String())
		}
		resp := decodeMultistatus(t, rr).responseForHref(t, href)
		resp.assertPropstatNames(t, http.StatusOK, davQN("displayname"), davQN("principal-URL"), davQN("current-user-principal"))
		resp.assertPropHrefs(t, davQN("principal-URL"), href)
		resp.assertPropHrefs(t, davQN("current-user-principal"), "/dav/principals/1/")
	}
	for _, hidden := range []string{"/dav/principals/2/", "/dav/principals/99/", "/dav/principals/03/"} {
		if rr := serveDirectAs(h, user, "PROPFIND", hidden, "0", propfindSelectorBody("<D:displayname/>")); rr.Code != http.StatusNotFound {
			t.Errorf("PROPFIND %s = %d, want 404: %s", hidden, rr.Code, rr.Body.String())
		}
	}
}
