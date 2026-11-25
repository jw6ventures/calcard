package dav

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

const (
	conditionalCalendarQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>
</C:calendar-query>`
	conditionalCalendarMultigetBody = `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <D:href>/dav/calendars/5/event.ics</D:href>
</C:calendar-multiget>`
	conditionalFreeBusyBody = `<?xml version="1.0" encoding="utf-8"?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20260101T000000Z" end="20270101T000000Z"/>
</C:free-busy-query>`
	conditionalAddressBookQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<C:addressbook-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:prop><D:getetag/></D:prop>
  <C:filter><C:prop-filter name="FN"/></C:filter>
</C:addressbook-query>`
	conditionalAddressBookMultigetBody = `<?xml version="1.0" encoding="utf-8"?>
<C:addressbook-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:prop><D:getetag/></D:prop>
  <D:href>/dav/addressbooks/6/event.vcf</D:href>
</C:addressbook-multiget>`
	conditionalSyncCollectionBody = `<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:"><D:sync-token/><D:sync-level>1</D:sync-level><D:prop><D:getetag/></D:prop></D:sync-collection>`
	conditionalExpandPropertyBody = `<?xml version="1.0" encoding="utf-8"?>
<D:expand-property xmlns:D="DAV:"><D:property name="owner"/></D:expand-property>`
	conditionalPrincipalSearchPropertySetBody = `<?xml version="1.0" encoding="utf-8"?>
<D:principal-search-property-set xmlns:D="DAV:"/>`
)

// conditionalRead is one PROPFIND or REPORT against a conditionalFixture, and
// what it answers when it succeeds.
type conditionalRead struct {
	name, method, target, depth, body string
	want                              int
}

func (read conditionalRead) header(conditions map[string]string) map[string]string {
	header := map[string]string{"Depth": read.depth}
	for key, value := range conditions {
		header[key] = value
	}
	return header
}

func conditionalReads() []conditionalRead {
	return []conditionalRead{
		{name: "PROPFIND of a calendar", method: "PROPFIND", target: "/dav/calendars/5/", depth: "1", want: http.StatusMultiStatus},
		{name: "PROPFIND of a calendar object", method: "PROPFIND", target: "/dav/calendars/5/event.ics", depth: "0", want: http.StatusMultiStatus},
		{name: "PROPFIND of an address book", method: "PROPFIND", target: "/dav/addressbooks/6/", depth: "1", want: http.StatusMultiStatus},
		{name: "PROPFIND of a principal", method: "PROPFIND", target: "/dav/principals/1/", depth: "0", want: http.StatusMultiStatus},
		{name: "calendar-query", method: "REPORT", target: "/dav/calendars/5/", depth: "1", body: conditionalCalendarQueryBody, want: http.StatusMultiStatus},
		{name: "calendar-multiget", method: "REPORT", target: "/dav/calendars/5/", depth: "0", body: conditionalCalendarMultigetBody, want: http.StatusMultiStatus},
		{name: "free-busy-query", method: "REPORT", target: "/dav/calendars/5/", depth: "1", body: conditionalFreeBusyBody, want: http.StatusOK},
		{name: "sync-collection", method: "REPORT", target: "/dav/calendars/5/", depth: "0", body: conditionalSyncCollectionBody, want: http.StatusMultiStatus},
		{name: "expand-property", method: "REPORT", target: "/dav/calendars/5/", depth: "0", body: conditionalExpandPropertyBody, want: http.StatusMultiStatus},
		{name: "addressbook-query", method: "REPORT", target: "/dav/addressbooks/6/", depth: "1", body: conditionalAddressBookQueryBody, want: http.StatusMultiStatus},
		{name: "addressbook-multiget", method: "REPORT", target: "/dav/addressbooks/6/", depth: "0", body: conditionalAddressBookMultigetBody, want: http.StatusMultiStatus},
		{name: "principal-search-property-set", method: "REPORT", target: "/dav/principals/", depth: "0", body: conditionalPrincipalSearchPropertySetBody, want: http.StatusOK},
	}
}

// RFC 4918 §10.4 gives the If header its meaning on every method, the reads
// included: a PROPFIND or REPORT whose If header holds for no list fails with
// 412, and the same read with a header that holds is answered.
func TestRFC4918_FalseIfHeaderFailsEveryReadMethod(t *testing.T) {
	for _, read := range conditionalReads() {
		t.Run(read.name, func(t *testing.T) {
			f := newConditionalFixture()
			for _, tc := range []struct {
				list string
				want int
			}{
				{`(["bogus"])`, http.StatusPreconditionFailed},
				{`(<urn:uuid:nonexistent>)`, http.StatusPreconditionFailed},
				{`(Not ["bogus"])`, read.want},
			} {
				if rr := f.serve(read.method, read.target, read.body, read.header(ifHeader(tc.list))); rr.Code != tc.want {
					t.Fatalf("with If: %s = %d, want %d: %s", tc.list, rr.Code, tc.want, rr.Body.String())
				}
			}
		})
	}
}

// §10.4.3 matches each list against the state of the resource it is about:
// the Request-URI's entity tag or sync token, a tagged resource's, and the
// tokens of the locks whose scope includes it.
func TestRFC4918_IfHeaderOnReadMatchesResourceState(t *testing.T) {
	const token = conditionalLockToken
	calendarSync := buildSyncToken("cal", 5, conditionalCollectionUpdated)
	bookSync := buildSyncToken("card", 6, conditionalCollectionUpdated)
	staleBookSync := buildSyncToken("card", 6, conditionalCollectionUpdated.Add(-1))
	reads := conditionalReads()
	propfindObject, calendarQuery, multiget, addressBookQuery := reads[1], reads[4], reads[5], reads[9]
	for _, tc := range []struct {
		name string
		read conditionalRead
		lock *store.Lock
		if_  string
		want int
	}{
		{name: "object entity tag", read: propfindObject, if_: `(["e1"])`, want: http.StatusMultiStatus},
		{name: "weak object entity tag", read: propfindObject, if_: `([W/"e1"])`, want: http.StatusMultiStatus},
		{name: "stale object entity tag", read: propfindObject, if_: `(["e0"])`, want: http.StatusPreconditionFailed},
		{name: "held lock token", read: propfindObject, lock: heldLock(token, "/dav/calendars/5/event", "0"), if_: `(<` + token + `>)`, want: http.StatusMultiStatus},
		{name: "held lock token with a stale entity tag", read: propfindObject, lock: heldLock(token, "/dav/calendars/5/event", "0"),
			if_: `(<` + token + `> ["e0"])`, want: http.StatusPreconditionFailed},
		{name: "collection lock token", read: calendarQuery, lock: heldLock(token, "/dav/calendars/5", "infinity"), if_: `(<` + token + `>)`, want: http.StatusMultiStatus},
		{name: "calendar sync token", read: calendarQuery, if_: `(<` + calendarSync + `>)`, want: http.StatusMultiStatus},
		{name: "address book sync token", read: addressBookQuery, if_: `(<` + bookSync + `>)`, want: http.StatusMultiStatus},
		{name: "stale address book sync token", read: addressBookQuery, if_: `(<` + staleBookSync + `>)`, want: http.StatusPreconditionFailed},
		{name: "tagged member entity tag", read: multiget, if_: `</dav/calendars/5/event.ics> (["e1"])`, want: http.StatusMultiStatus},
		{name: "stale tagged member entity tag", read: multiget, if_: `</dav/calendars/5/event.ics> (["e0"])`, want: http.StatusPreconditionFailed},
		{name: "tagged missing member", read: multiget, if_: `</dav/calendars/5/missing.ics> (["e1"])`, want: http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f *conditionalFixture
			if tc.lock != nil {
				f = newConditionalFixture(tc.lock)
			} else {
				f = newConditionalFixture()
			}
			if rr := f.serve(tc.read.method, tc.read.target, tc.read.body, tc.read.header(ifHeader(tc.if_))); rr.Code != tc.want {
				t.Fatalf("with If: %s = %d, want %d: %s", tc.if_, rr.Code, tc.want, rr.Body.String())
			}
		})
	}
}

// RFC 9110 §13.2.2 evaluates If-Match, If-None-Match and If-Unmodified-Since
// for a PROPFIND or REPORT as for any method other than GET and HEAD, so a
// failing If-None-Match is a 412 rather than a 304.
func TestRFC9110_ReadMethodsHonourConditionalFields(t *testing.T) {
	reads := conditionalReads()
	propfindObject, addressBookQuery := reads[1], reads[9]
	for _, tc := range []struct {
		name   string
		read   conditionalRead
		header map[string]string
		want   int
	}{
		{name: "current If-Match", read: propfindObject, header: map[string]string{"If-Match": `"e1"`}, want: http.StatusMultiStatus},
		{name: "stale If-Match", read: propfindObject, header: map[string]string{"If-Match": `"e0"`}, want: http.StatusPreconditionFailed},
		{name: "matching If-None-Match", read: propfindObject, header: map[string]string{"If-None-Match": `"e1"`}, want: http.StatusPreconditionFailed},
		{name: "other If-None-Match", read: propfindObject, header: map[string]string{"If-None-Match": `"e0"`}, want: http.StatusMultiStatus},
		{name: "If-Unmodified-Since before the change", read: propfindObject,
			header: map[string]string{"If-Unmodified-Since": conditionalModified.Add(-time.Minute).Format(http.TimeFormat)}, want: http.StatusPreconditionFailed},
		{name: "If-Match star on a collection", read: addressBookQuery, header: map[string]string{"If-Match": "*"}, want: http.StatusMultiStatus},
		{name: "If-None-Match star on a collection", read: addressBookQuery, header: map[string]string{"If-None-Match": "*"}, want: http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConditionalFixture()
			if rr := f.serve(tc.read.method, tc.read.target, tc.read.body, tc.read.header(tc.header)); rr.Code != tc.want {
				t.Fatalf("%v = %d, want %d: %s", tc.header, rr.Code, tc.want, rr.Body.String())
			}
		})
	}
}

// RFC 4918 §20.7: the preconditions of a read must disclose nothing about
// what the requester may not read. Every read in one group differs only in an
// entity tag or sync token the requester guesses, or in whether the object it
// names exists, so all of them get the same answer; and a read refused
// without conditions is refused the same way with them, as RFC 9110 §13.2.1
// ignores the preconditions of a request that would fail anyway.
func TestRFC4918_ReadPreconditionsDiscloseNothingToANonReader(t *testing.T) {
	syncTokens := func(kind string, id int64) []map[string]string {
		return []map[string]string{
			ifHeader(`(<` + buildSyncToken(kind, id, conditionalCollectionUpdated) + `>)`),
			ifHeader(`(<` + buildSyncToken(kind, id, conditionalCollectionUpdated.Add(-1)) + `>)`),
		}
	}
	groups := [][]map[string]string{
		{ifHeader(`(["e1"])`), ifHeader(`(["wrong"])`)},
		{ifHeader(`(Not ["e1"])`), ifHeader(`(Not ["wrong"])`)},
		{ifHeader(`</dav/calendars/5/event.ics> (["e1"])`), ifHeader(`</dav/calendars/5/event.ics> (["wrong"])`), ifHeader(`</dav/calendars/5/missing.ics> (["e1"])`)},
		{ifHeader(`</dav/addressbooks/6/event.vcf> (["e1"])`), ifHeader(`</dav/addressbooks/6/event.vcf> (["wrong"])`), ifHeader(`</dav/addressbooks/6/missing.vcf> (["e1"])`)},
		syncTokens("cal", 5),
		syncTokens("card", 6),
		{{"If-Match": `"e1"`}, {"If-Match": `"wrong"`}},
		{{"If-None-Match": `"e1"`}, {"If-None-Match": `"wrong"`}},
	}
	for _, requester := range []struct {
		name   string
		user   *store.User
		grants []store.ACLEntry
	}{
		{name: "stranger", user: conditionalStranger},
		{name: "writer", user: conditionalWriter, grants: append(writeOnlyGrants("/dav/calendars/5"), writeOnlyGrants("/dav/addressbooks/6")...)},
	} {
		for _, read := range conditionalReads() {
			if strings.HasPrefix(read.target, "/dav/principals/") {
				continue
			}
			targets := []string{read.target}
			if strings.Contains(read.target, "/event.") {
				targets = append(targets, strings.Replace(read.target, "/event.", "/missing.", 1))
			}
			t.Run(requester.name+"/"+read.name, func(t *testing.T) {
				probe := func(target string, header map[string]string) (int, string) {
					p := disclosureProbe{user: requester.user, grants: requester.grants, method: read.method, target: target, body: read.body}
					rr := p.send(read.header(header))
					return rr.Code, rr.Body.String()
				}
				for _, target := range targets {
					code, body := probe(target, nil)
					if code < http.StatusMultipleChoices {
						continue
					}
					for _, group := range groups {
						for _, header := range group {
							if gotCode, gotBody := probe(target, header); gotCode != code || gotBody != body {
								t.Fatalf("%s refused without conditions answers differently with %v:\nnone: %d %s\nwith: %d %s", target, header, code, body, gotCode, gotBody)
							}
						}
					}
				}
				for _, group := range groups {
					firstCode, firstBody := probe(targets[0], group[0])
					for _, target := range targets {
						for _, header := range group {
							if code, body := probe(target, header); code != firstCode || body != strings.Replace(firstBody, targets[0], target, 1) {
								t.Fatalf("answers differ:\n%s %v: %d %s\n%s %v: %d %s", targets[0], group[0], firstCode, firstBody, target, header, code, body)
							}
						}
					}
				}
			})
		}
	}
}

// A requester granted only DAV:read-free-busy reaches a free-busy-query's
// answer, so its preconditions are evaluated, but against the state it may
// read, which holds no entity tag or sync token of the calendar's: a guess
// that is right and one that is wrong fail alike.
func TestRFC4918_FreeBusyPreconditionsDiscloseNothingToAFreeBusyReader(t *testing.T) {
	freeBusy := conditionalReads()[6]
	probe := disclosureProbe{
		user: conditionalStranger, method: freeBusy.method, target: freeBusy.target, body: freeBusy.body,
		grants: []store.ACLEntry{{ResourcePath: "/dav/calendars/5", PrincipalHref: "/dav/principals/9/", IsGrant: true, Privilege: "read-free-busy"}},
	}
	if rr := probe.send(freeBusy.header(nil)); rr.Code != http.StatusOK {
		t.Fatalf("unconditional free-busy-query = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	for _, guesses := range [][]string{
		{`</dav/calendars/5/event.ics> (["e1"])`, `</dav/calendars/5/event.ics> (["wrong"])`, `</dav/calendars/5/missing.ics> (["e1"])`},
		{`(<` + buildSyncToken("cal", 5, conditionalCollectionUpdated) + `>)`, `(<` + buildSyncToken("cal", 5, conditionalCollectionUpdated.Add(-1)) + `>)`},
	} {
		for _, guess := range guesses {
			if rr := probe.send(freeBusy.header(ifHeader(guess))); rr.Code != http.StatusPreconditionFailed {
				t.Fatalf("If: %s = %d, want 412: %s", guess, rr.Code, rr.Body.String())
			}
		}
	}
}
