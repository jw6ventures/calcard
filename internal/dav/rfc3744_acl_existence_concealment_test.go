package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 3744 section 3 lets a server answer 404 where a privilege hides a
// resource's existence, and CalCard does so for a principal that may not read
// a resource: the ACL method, the ACL reports, expand-property and a PROPFIND
// of DAV:acl each answer such a principal exactly as they answer a request for
// a resource that is not there.
var aclFamilyRequests = []struct {
	name, method, depth, body string
}{
	{"acl-principal-prop-set", "REPORT", "0", `<D:acl-principal-prop-set xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:acl-principal-prop-set>`},
	{"ACL", "ACL", "", `<D:acl xmlns:D="DAV:"/>`},
	{"expand-property", "REPORT", "0", `<D:expand-property xmlns:D="DAV:"><D:property name="owner"><D:property name="displayname"/></D:property></D:expand-property>`},
	{"PROPFIND acl", "PROPFIND", "0", `<D:propfind xmlns:D="DAV:"><D:prop><D:acl/></D:prop></D:propfind>`},
}

var aclFamilyTargets = []struct {
	name, existing, missing string
	member                  bool
}{
	{name: "calendar", existing: "/dav/calendars/5/", missing: "/dav/calendars/99/"},
	{name: "event", existing: "/dav/calendars/5/event.ics", missing: "/dav/calendars/5/missing.ics", member: true},
	{name: "address book", existing: "/dav/addressbooks/6/", missing: "/dav/addressbooks/99/"},
	{name: "contact", existing: "/dav/addressbooks/6/event.vcf", missing: "/dav/addressbooks/6/missing.vcf", member: true},
}

func TestACLFamilyAnswersAnUnreadableTargetAsAMissingOne(t *testing.T) {
	principals := []struct {
		name    string
		entries func(collection string) []store.ACLEntry
		members bool
	}{
		{name: "stranger", entries: func(string) []store.ACLEntry { return nil }},
		{name: "reader denied read on the member", members: true, entries: func(collection string) []store.ACLEntry {
			return []store.ACLEntry{delegateACE(collection, "read", true), delegateACE(collection+"/event", "read", false)}
		}},
	}
	delegate := &store.User{ID: 2}
	for _, principal := range principals {
		for _, target := range aclFamilyTargets {
			if principal.members && !target.member {
				continue
			}
			h := objectWriteServer(&fakeLockRepo{}, principal.entries(collectionOfTarget(target.existing)))
			for _, request := range aclFamilyRequests {
				t.Run(principal.name+"/"+target.name+"/"+request.name, func(t *testing.T) {
					existing := serveDirectAs(h.ServeHTTP, delegate, request.method, target.existing, request.depth, request.body)
					missing := serveDirectAs(h.ServeHTTP, delegate, request.method, target.missing, request.depth, request.body)
					assertAnsweredAsAbsent(t, missing, target.missing)
					// The two answers may differ only in naming their own Request-URI.
					existingBody := strings.ReplaceAll(existing.Body.String(), target.existing, "{target}")
					missingBody := strings.ReplaceAll(missing.Body.String(), target.missing, "{target}")
					if existing.Code != missing.Code || existingBody != missingBody {
						t.Fatalf("answer differs by existence:\nexisting: %d %s\nmissing:  %d %s", existing.Code, existing.Body.String(), missing.Code, missing.Body.String())
					}
				})
			}
		}
	}
}

// assertAnsweredAsAbsent requires a 404, or for a PROPFIND-built multistatus
// the one DAV:response it holds to carry a 404 status for href.
func assertAnsweredAsAbsent(t *testing.T, rr *httptest.ResponseRecorder, href string) {
	t.Helper()
	if rr.Code == http.StatusNotFound {
		return
	}
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("missing target = %d, want 404: %s", rr.Code, rr.Body.String())
	}
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, href)
	ms.responseForHref(t, href).assertResponseStatus(t, http.StatusNotFound)
}

func collectionOfTarget(target string) string {
	if strings.HasPrefix(target, "/dav/calendars/") {
		return "/dav/calendars/5"
	}
	return "/dav/addressbooks/6"
}
