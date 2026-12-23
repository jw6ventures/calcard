package dav

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// memberBodySelections are the requests answering for one member through the
// PROPFIND builder, each marked by whether its answer carries the member's
// stored body. PROPFIND never returns calendar-data or address-data, so only
// an expand-property report naming them sends it.
var memberBodySelections = []struct {
	name, method, body string
	sendsBody          bool
	alsoDepth1         bool
}{
	{name: "getetag", method: "PROPFIND", body: propfindSelectorBody(`<D:getetag/>`)},
	{name: "getetag and getcontenttype", method: "PROPFIND", body: propfindSelectorBody(`<D:getetag/><D:getcontenttype/>`), alsoDepth1: true},
	{name: "data selectors", method: "PROPFIND", body: propfindSelectorBody(`<C:calendar-data xmlns:C="urn:ietf:params:xml:ns:caldav"/><R:address-data xmlns:R="urn:ietf:params:xml:ns:carddav"/><D:getetag/>`)},
	{name: "dead, unknown and computed", method: "PROPFIND", body: propfindSelectorBody(`<X:note/><X:absent/><D:resourcetype/><D:current-user-privilege-set/><D:supported-report-set/><D:getcontentlength/>`)},
	{name: "propname", method: "PROPFIND", body: `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`},
	{name: "allprop", method: "PROPFIND", body: `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`, alsoDepth1: true},
	{name: "allprop include", method: "PROPFIND", body: `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:" xmlns:X="urn:x"><D:allprop/><D:include><X:note/><D:acl/></D:include></D:propfind>`},
	{name: "empty body", method: "PROPFIND"},
	{name: "expand-property data", method: "REPORT", sendsBody: true, body: `<D:expand-property xmlns:D="DAV:"><D:property name="getetag"/>` +
		`<D:property name="calendar-data" namespace="urn:ietf:params:xml:ns:caldav"/><D:property name="address-data" namespace="urn:ietf:params:xml:ns:carddav"/></D:expand-property>`},
	{name: "expand-property getetag", method: "REPORT", body: `<D:expand-property xmlns:D="DAV:"><D:property name="getetag"/><D:property name="getcontenttype"/></D:expand-property>`},
}

// memberBodyTarget is a member path of one of the fixtures and whether its
// member is stored and readable by each user.
type memberBodyTarget struct {
	name, target string
	readableBy   []*store.User
}

var memberBodyUsers = []struct {
	name string
	user *store.User
}{{"owner", roundTripOwner}, {"sharee", roundTripSharee}, {"stranger", roundTripStranger}}

// memberBodyDomain is one fixture: a collection, its members' paths, and the
// counts of the reads that return a stored body.
type memberBodyDomain struct {
	name       string
	targets    []memberBodyTarget
	newFixture func() (*DavServer, func() int)
}

var memberBodyDomains = []memberBodyDomain{
	{
		name: "calendar",
		targets: []memberBodyTarget{
			{"readable", roundTripCollection + "event-1.ics", []*store.User{roundTripOwner, roundTripSharee}},
			{"denied to sharee", roundTripCollection + "event-2.ics", []*store.User{roundTripOwner}},
			{"missing", roundTripCollection + "event-9.ics", nil},
		},
		newFixture: newMemberBodyCalendarFixture,
	},
	{
		name: "address book",
		targets: []memberBodyTarget{
			{"readable vCard 3", syncRemovalBookMembers + "alice.vcf", []*store.User{roundTripOwner, roundTripSharee}},
			{"denied to sharee vCard 4", syncRemovalBookMembers + "secret.vcf", []*store.User{roundTripOwner}},
			{"missing", syncRemovalBookMembers + "nobody.vcf", nil},
		},
		newFixture: newMemberBodyAddressBookFixture,
	},
}

// newMemberBodyCalendarFixture is newRoundTripFixture with a dead property
// stored on event-1 and on calendar 1. It returns the count of the event reads
// that carry a stored body.
func newMemberBodyCalendarFixture() (*DavServer, func() int) {
	f := newRoundTripFixture()
	f.h.store.DeadProperties = memberBodyDeadProperties("/dav/calendars/1", "/dav/calendars/1/event-1")
	return f.h, func() int { return f.events.resourceLookupCount + f.events.batchResourceLookupCount }
}

// newMemberBodyAddressBookFixture is newSyncRemovalFixture with a vCard 4
// member secret, whose own ACL denies the sharee read, and a dead property
// stored on alice and on address book 3. It returns the count of the contact
// reads that carry a stored body.
func newMemberBodyAddressBookFixture() (*DavServer, func() int) {
	h, _ := newSyncRemovalFixture()
	contacts := h.store.Contacts.(*fakeContactRepo)
	// The answers report DAV:getlastmodified, which the golden file holds.
	contacts.contacts["3:alice"].LastModified = limitsFixtureModified
	contacts.contacts["3:secret"] = &store.Contact{
		ID: 2, AddressBookID: 3, UID: "secret", ResourceName: "secret",
		RawVCard: buildVCard("4.0", "UID:secret", "FN:Secret", "PHOTO:data:image/png;base64,AAAA"), ETag: "secret-etag",
		LastModified: contacts.contacts["3:alice"].LastModified,
	}
	h.store.DeadProperties = memberBodyDeadProperties("/dav/addressbooks/3", "/dav/addressbooks/3/alice")
	return h, func() int { return contacts.resourceLookupCount + contacts.batchResourceLookupCount }
}

func memberBodyDeadProperties(paths ...string) *fakeDeadPropertyRepo {
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{}}
	for _, path := range paths {
		dead.properties[path] = map[string]store.DeadProperty{
			"urn:x\x00note": {ResourcePath: path, NamespaceURI: "urn:x", LocalName: "note", InnerXML: "note of " + path},
		}
	}
	return dead
}

// memberBodyAnswers serves every request of the matrix, each on a fresh
// fixture, handing each answer to visit with its key and the body reads it made.
func memberBodyAnswers(t *testing.T, visit func(key string, domain memberBodyDomain, target memberBodyTarget, user *store.User, sendsBody bool, status int, body string, bodyReads int)) {
	t.Helper()
	for _, domain := range memberBodyDomains {
		for _, user := range memberBodyUsers {
			for _, target := range domain.targets {
				for _, selection := range memberBodySelections {
					depths := []string{"0"}
					if selection.alsoDepth1 {
						depths = append(depths, "1")
					}
					for _, depth := range depths {
						h, bodyReads := domain.newFixture()
						rr := serveDirectAs(h, user.user, selection.method, target.target, depth, selection.body)
						key := fmt.Sprintf("%s/%s/%s/Depth:%s/%s", domain.name, user.name, target.name, depth, selection.name)
						visit(key, domain, target, user.user, selection.sendsBody, rr.Code, rr.Body.String(), bodyReads())
					}
				}
			}
		}
	}
}

const memberBodyGoldenPath = "testdata/propfind_member_body_golden.json"

// A request answering for one member answers exactly what it answered when
// the member was always read with its body: every selection mode, for the
// owner, a sharee and a stranger, on a readable, an unreadable and a missing
// member of a calendar and of an address book, matches the answer recorded
// before. CALCARD_UPDATE_GOLDEN=1 records the current answers instead.
func TestPropfindMemberAnswersMatchGolden(t *testing.T) {
	got := map[string]string{}
	memberBodyAnswers(t, func(key string, _ memberBodyDomain, _ memberBodyTarget, _ *store.User, _ bool, status int, body string, _ int) {
		got[key] = fmt.Sprintf("%d\n%s", status, body)
	})

	if os.Getenv("CALCARD_UPDATE_GOLDEN") == "1" {
		var encoded bytes.Buffer
		encoder := json.NewEncoder(&encoded)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(got); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(memberBodyGoldenPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(memberBodyGoldenPath, encoded.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(memberBodyGoldenPath)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]string
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) != len(got) {
		t.Errorf("golden holds %d answers, the test produced %d", len(want), len(got))
	}
	for name, body := range got {
		if body != want[name] {
			t.Errorf("%s answered\n%s\nwant\n%s", name, body, want[name])
		}
	}
}

// A member's stored body is read only for an answer that sends it: no
// PROPFIND does, whatever it selects, while an expand-property report naming
// the data of a member the user may read still reads it.
func TestPropfindMemberReadsBodyOnlyWhenSent(t *testing.T) {
	memberBodyAnswers(t, func(key string, _ memberBodyDomain, target memberBodyTarget, user *store.User, sendsBody bool, status int, body string, bodyReads int) {
		readable := false
		for _, reader := range target.readableBy {
			readable = readable || reader == user
		}
		switch {
		case sendsBody && readable && bodyReads != 1:
			t.Errorf("%s read the stored body %d times, want once; answer %d: %s", key, bodyReads, status, body)
		case !sendsBody && bodyReads != 0:
			t.Errorf("%s read the stored body %d times, which it does not send; answer %d: %s", key, bodyReads, status, body)
		}
	})
}

// The answer is built from the member's metadata row, so the one read it
// makes of the member names it alone and is the store's metadata read.
func TestPropfindMemberEntityTagReadsMetadataOnce(t *testing.T) {
	f := newRoundTripFixture()
	rr := serveDirectAs(f.h, roundTripOwner, "PROPFIND", roundTripCollection+"event-1.ics", "0", propfindSelectorBody(`<D:getetag/>`))
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, roundTripCollection+"event-1.ics")
	if f.events.metadataLookupCount != 1 || f.events.resourceLookupCount != 0 || f.events.batchResourceLookupCount != 0 {
		t.Errorf("getetag PROPFIND read metadata %d times and bodies %d+%d times, want 1 and none",
			f.events.metadataLookupCount, f.events.resourceLookupCount, f.events.batchResourceLookupCount)
	}
}
