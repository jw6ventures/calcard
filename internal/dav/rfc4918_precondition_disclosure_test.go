package dav

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4918 §20.7 and RFC 3744 §7.1.1: a precondition must not tell a
// principal who may not read a resource what state it is in. Every request
// in one of these groups differs only in an entity tag or sync token the
// requester guesses, or in whether the resource it names exists, so all of
// them get the same answer.
type disclosureProbe struct {
	name    string
	user    *store.User
	grants  []store.ACLEntry
	method  string
	target  string
	body    string
	headers []map[string]string
}

var (
	// conditionalWriter may write content into and bind members of the
	// fixture's collections, but read nothing in them.
	conditionalWriter = &store.User{ID: 2, PrimaryEmail: "writer@example.com"}
	// conditionalStranger owns calendar 9 and address book 10 and nothing
	// else.
	conditionalStranger = &store.User{ID: 9, PrimaryEmail: "stranger@example.com"}
)

func writeOnlyGrants(collection string) []store.ACLEntry {
	return []store.ACLEntry{
		{ResourcePath: collection, PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		{ResourcePath: collection, PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
	}
}

func disclosureProbes(d conditionalDomain) []disclosureProbe {
	own := map[string]string{"calendar": "/dav/calendars/9/new.ics", "address book": "/dav/addressbooks/10/new.vcf"}[d.name]
	currentSync := map[string]string{"calendar": buildSyncToken("cal", 5, conditionalCollectionUpdated), "address book": buildSyncToken("card", 6, conditionalCollectionUpdated)}[d.name]
	staleSync := map[string]string{"calendar": buildSyncToken("cal", 5, conditionalCollectionUpdated.Add(-1)), "address book": buildSyncToken("card", 6, conditionalCollectionUpdated.Add(-1))}[d.name]
	tagged := func(href, list string) map[string]string {
		return map[string]string{"If": "<" + href + "> " + list, "Content-Type": d.contentType}
	}
	missing := func(header map[string]string) map[string]string {
		header["X-Probe-Target"] = d.member("missing")
		return header
	}
	return []disclosureProbe{
		{name: "If-Match on a LOCK by a writer that may not read", user: conditionalWriter, grants: writeOnlyGrants(d.collection),
			method: "LOCK", target: d.member("event"), body: exclusiveWriteLockBody,
			headers: []map[string]string{{"If-Match": `"e1"`}, {"If-Match": `"wrong"`}, missing(map[string]string{"If-Match": `"e1"`})}},
		{name: "tagged entity tag on the stranger's own PUT", user: conditionalStranger, method: http.MethodPut, target: own, body: d.body("new"),
			headers: []map[string]string{tagged(d.member("event"), `(["e1"])`), tagged(d.member("event"), `(["wrong"])`), tagged(d.member("missing"), `(["e1"])`)}},
		{name: "tagged negated entity tag on the stranger's own PUT", user: conditionalStranger, method: http.MethodPut, target: own, body: d.body("new"),
			headers: []map[string]string{tagged(d.member("event"), `(Not ["e1"])`), tagged(d.member("event"), `(Not ["wrong"])`), tagged(d.member("missing"), `(Not ["e1"])`)}},
		{name: "tagged sync token on the stranger's own PUT", user: conditionalStranger, method: http.MethodPut, target: own, body: d.body("new"),
			headers: []map[string]string{tagged(d.collection+"/", "(<"+currentSync+">)"), tagged(d.collection+"/", "(<"+staleSync+">)")}},
		{name: "If-None-Match on a stranger's GET", user: conditionalStranger, method: http.MethodGet, target: d.member("event"),
			headers: []map[string]string{{"If-None-Match": `"e1"`}, {"If-None-Match": `"wrong"`}, missing(map[string]string{"If-None-Match": `"e1"`})}},
		{name: "If-None-Match on a stranger's HEAD", user: conditionalStranger, method: http.MethodHead, target: d.member("event"),
			headers: []map[string]string{{"If-None-Match": `"e1"`}, {"If-None-Match": `"wrong"`}, missing(map[string]string{"If-None-Match": `"e1"`})}},
	}
}

func TestRFC4918_PreconditionsDiscloseNothingToANonReader(t *testing.T) {
	for _, d := range conditionalDomains {
		for _, probe := range disclosureProbes(d) {
			t.Run(d.name+"/"+probe.name, func(t *testing.T) {
				first := probe.send(probe.headers[0])
				for _, header := range probe.headers[1:] {
					if rr := probe.send(header); rr.Code != first.Code || rr.Body.String() != first.Body.String() {
						t.Fatalf("answers differ:\n%v: %d %s\n%v: %d %s", probe.headers[0], first.Code, first.Body.String(), header, rr.Code, rr.Body.String())
					}
				}
			})
		}
	}
}

// The write probes reach the precondition evaluation: without conditions the
// writer may lock the member and the stranger may write into its own
// collection.
func TestRFC4918_DisclosureProbesAreAuthorized(t *testing.T) {
	for _, d := range conditionalDomains {
		for _, probe := range disclosureProbes(d) {
			if probe.method == http.MethodGet || probe.method == http.MethodHead {
				continue
			}
			t.Run(d.name+"/"+probe.name, func(t *testing.T) {
				if rr := probe.send(map[string]string{"Content-Type": d.contentType}); rr.Code >= http.StatusMultipleChoices {
					t.Fatalf("unconditional %s = %d, want success: %s", probe.method, rr.Code, rr.Body.String())
				}
			})
		}
	}
}

// send sends the probe with header in a fixture of its own. X-Probe-Target,
// when present, replaces the probe's target and is not sent.
func (p disclosureProbe) send(header map[string]string) *httptest.ResponseRecorder {
	f := newConditionalFixture()
	f.acl.entries = p.grants
	f.calendars.calendars[9] = &store.Calendar{ID: 9, UserID: conditionalStranger.ID, Name: "Mine", UpdatedAt: conditionalCollectionUpdated}
	f.books.books[10] = &store.AddressBook{ID: 10, UserID: conditionalStranger.ID, Name: "Mine", UpdatedAt: conditionalCollectionUpdated}
	sent := map[string]string{}
	target := p.target
	for key, value := range header {
		if key == "X-Probe-Target" {
			target = value
			continue
		}
		sent[key] = value
	}
	return f.serveAs(p.user, p.method, target, p.body, sent)
}
