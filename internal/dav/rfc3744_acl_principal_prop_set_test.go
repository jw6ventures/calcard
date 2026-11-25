package dav

import (
	"encoding/xml"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// aclPrincipalPropSetServer serves user 1's calendar 5, whose ACL names users
// 2 and 3, a principal (77) whose user no longer exists, and DAV:authenticated,
// with extra entries appended.
func aclPrincipalPropSetServer(extra ...store.ACLEntry) *DavServer {
	owner := store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"}
	calendar := store.Calendar{ID: 5, UserID: owner.ID, Name: "Work"}
	entries := []store.ACLEntry{
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read", Position: 0},
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/3/", IsGrant: true, Privilege: "read", Position: 1},
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/3/", IsGrant: true, Privilege: "read-acl", Position: 1},
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/77/", IsGrant: true, Privilege: "read", Position: 2},
		{ResourcePath: "/dav/calendars/5", PrincipalHref: "DAV:authenticated", IsGrant: true, Privilege: "read-free-busy", Position: 3},
	}
	return NewDavServer(Options{Store: &store.Store{
		Users: &aclReportUserRepo{users: map[int64]store.User{
			1: owner,
			2: {ID: 2, PrimaryEmail: "delegate@example.com", FullName: "Delegate"},
			3: {ID: 3, PrimaryEmail: "auditor@example.com", FullName: "Auditor"},
		}},
		Calendars:  &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:     &fakeEventRepo{events: map[string]*store.Event{}},
		ACLEntries: &fakeACLRepo{entries: append(entries, extra...)},
	}})
}

// RFC 3744 section 9.2 has the report carry a DAV:response for every
// principal an ACE names by http(s) URL. One the requester may not read is
// answered as one that no longer exists, a 404, so the report neither drops it
// nor discloses its properties.
func TestACLPrincipalPropSetAnswersForEveryPrincipalTheACLNames(t *testing.T) {
	const body = `<D:acl-principal-prop-set xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:acl-principal-prop-set>`
	readable := store.ACLEntry{ResourcePath: "/dav/principals/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"}
	tests := []struct {
		name      string
		extra     []store.ACLEntry
		displayed map[string]string
		absent    []string
	}{
		{name: "only the owner readable", displayed: map[string]string{"/dav/principals/1/": "Owner"}, absent: []string{"/dav/principals/2/", "/dav/principals/3/", "/dav/principals/77/"}},
		{name: "a principal granting the owner read", extra: []store.ACLEntry{readable}, displayed: map[string]string{"/dav/principals/1/": "Owner", "/dav/principals/2/": "Delegate"}, absent: []string{"/dav/principals/3/", "/dav/principals/77/"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(aclPrincipalPropSetServer(tc.extra...).ServeHTTP, &store.User{ID: 1, FullName: "Owner"}, "REPORT", "/dav/calendars/5/", "0", body)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			assertStrictMultistatus(t, rr.Body.Bytes(), []xml.Name{davQN("displayname")})
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, "/dav/principals/1/", "/dav/principals/2/", "/dav/principals/3/", "/dav/principals/77/")
			for href, name := range tc.displayed {
				ms.responseForHref(t, href).assertPropValue(t, davQN("displayname"), http.StatusOK, name)
			}
			for _, href := range tc.absent {
				ms.responseForHref(t, href).assertResponseStatus(t, http.StatusNotFound)
			}
		})
	}
}

// RFC 3744 section 9.2: the body holds one or more elements, at most one of
// them DAV:prop. Without a DAV:prop each principal is answered by href and
// status alone.
func TestACLPrincipalPropSetBodyGrammar(t *testing.T) {
	tests := []struct {
		name, body string
		status     int
	}{
		{"empty", `<D:acl-principal-prop-set xmlns:D="DAV:"/>`, http.StatusBadRequest},
		{"two props", `<D:acl-principal-prop-set xmlns:D="DAV:"><D:prop><D:displayname/></D:prop><D:prop><D:owner/></D:prop></D:acl-principal-prop-set>`, http.StatusBadRequest},
		{"an extension element alone", `<D:acl-principal-prop-set xmlns:D="DAV:" xmlns:X="urn:x"><X:hint/></D:acl-principal-prop-set>`, http.StatusMultiStatus},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(aclPrincipalPropSetServer().ServeHTTP, &store.User{ID: 1, FullName: "Owner"}, "REPORT", "/dav/calendars/5/", "", tc.body)
			if rr.Code != tc.status {
				t.Fatalf("REPORT = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
			if tc.status != http.StatusMultiStatus {
				return
			}
			assertStrictMultistatus(t, rr.Body.Bytes(), nil)
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, "/dav/principals/1/", "/dav/principals/2/", "/dav/principals/3/", "/dav/principals/77/")
			ms.responseForHref(t, "/dav/principals/1/").assertResponseStatus(t, http.StatusOK)
			ms.responseForHref(t, "/dav/principals/2/").assertResponseStatus(t, http.StatusNotFound)
		})
	}
}
