package dav

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// An addressbook-query looking for one match past the response limit builds
// and charges the matches certain to reach the answer, and holds at most one
// pending match past them, unbuilt: the match after that only tells the query
// it is truncated (RFC 6352 §8.6.2), so it is counted without its response
// being built, and the pending match then never is either.
func TestAddressBookQueryHoldsAtMostOnePendingTailMatch(t *testing.T) {
	cfg := byteBudgetConfig(defaultMaxMultistatusBytes)
	cfg.DAV.MaxMultistatusResponses = 3
	h, _ := largeCardServer(cfg, 6, 100)
	ctx := withDAVRequestState(context.Background())
	book := &store.AddressBook{ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: limitsFixtureModified, CTag: 1}
	contacts, err := h.store.Contacts.ListMetadataForBookPageAfter(ctx, 5, 0, multistatusPageSize)
	if err != nil || len(contacts) != 6 {
		t.Fatalf("contacts = %d, %v", len(contacts), err)
	}
	// The query's own bounds for a limit of three responses and no client
	// limit (addressBookQuery): two certain, one pending, a fourth counted.
	maxResponses := h.maxReportResponses()
	run := h.newAddressBookQueryRun(&store.User{ID: 1}, book, nil, &reportProp{}, nil, func(c store.Contact) string {
		return addressObjectHref("/dav/addressbooks/5/", contactResourceName(c))
	}, maxResponses+1, maxResponses-1)

	if err := run.page(ctx, contacts); err != nil {
		t.Fatal(err)
	}

	if run.matches != maxResponses+1 {
		t.Fatalf("matches = %d, want %d: the query must learn of the match past the limit", run.matches, maxResponses+1)
	}
	if got := len(run.out.responses); got != maxResponses-1 {
		t.Fatalf("built %d responses, want the %d certain ones", got, maxResponses-1)
	}
	if run.pending == nil || run.pending.UID != "contact-00003" {
		t.Fatalf("pending = %+v, want the third match held unbuilt", run.pending)
	}

	// The answer is the leading matches under the §8.6.2 truncation marker.
	responses, err := h.addressBookQuery(ctx, &store.User{ID: 1}, book, "/dav/addressbooks/5", nil, &reportProp{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(responses) != maxResponses || responses[len(responses)-1].Error == nil {
		t.Fatalf("answer = %d responses, want %d ending in the truncation marker", len(responses), maxResponses)
	}
}

const cardNoteQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:" xmlns:X="urn:test">
  <D:prop><D:getetag/><X:note/></D:prop>
  <card:filter/>
</card:addressbook-query>`

// noteCardServer is largeCardServer with a response limit of three and a
// urn:test note dead property of noteBytes octets on the third card.
func noteCardServer(t *testing.T, cards, noteBytes int) *DavServer {
	t.Helper()
	cfg := byteBudgetConfig(16 * 1024)
	cfg.DAV.MaxMultistatusResponses = 3
	h, _ := largeCardServer(cfg, cards, 10)
	path := "/dav/addressbooks/5/contact-00003"
	h.store.DeadProperties = &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		path: {"urn:test\x00note": {ResourcePath: path, NamespaceURI: "urn:test", LocalName: "note", InnerXML: strings.Repeat("n", noteBytes)}},
	}}
	return h
}

// A pending match the truncation marker replaces is never part of the
// answer, so nothing it would carry can fail the query: with a limit of
// three responses and four matches, a dead property on the third card larger
// than the whole answer may hold still answers 207 with the two certain cards
// and the RFC 6352 §8.6.2 marker, as a query that never read it would.
func TestAddressBookQueryLeavesATruncatedPendingMatchUndecorated(t *testing.T) {
	h := noteCardServer(t, 4, 32*1024)

	ms := decodeMultistatus(t, cardLimitsReportRequest(t, h, cardNoteQueryBody))

	if len(ms.Responses) != 3 {
		t.Fatalf("responses = %d, want two cards and the truncation marker: %+v", len(ms.Responses), ms.Responses)
	}
	for i, want := range []string{"/dav/addressbooks/5/contact-00001.vcf", "/dav/addressbooks/5/contact-00002.vcf"} {
		if got := ms.Responses[i].Hrefs; len(got) != 1 || got[0] != want {
			t.Fatalf("response %d hrefs = %v, want %s", i, got, want)
		}
	}
	marker := ms.Responses[2]
	if len(marker.Hrefs) != 1 || marker.Hrefs[0] != "/dav/addressbooks/5/" || !strings.Contains(marker.Status, "507") || marker.Error == nil {
		t.Fatalf("last response = %+v, want the collection's 507 truncation marker", marker)
	}
}

// A pending match no further match follows is the answer's last response,
// built and decorated once the query knows it stays.
func TestAddressBookQueryBuildsAPendingMatchThatStays(t *testing.T) {
	h := noteCardServer(t, 3, 64)

	rr := cardLimitsReportRequest(t, h, cardNoteQueryBody)
	ms := decodeMultistatus(t, rr)

	if len(ms.Responses) != 3 {
		t.Fatalf("responses = %d, want all three cards: %s", len(ms.Responses), rr.Body.String())
	}
	for i := range ms.Responses {
		want := fmt.Sprintf("/dav/addressbooks/5/contact-%05d.vcf", i+1)
		if got := ms.Responses[i].Hrefs; len(got) != 1 || got[0] != want {
			t.Fatalf("response %d hrefs = %v, want %s", i, got, want)
		}
	}
	if third := davResponseForHref(t, rr.Body.String(), "/dav/addressbooks/5/contact-00003.vcf"); !strings.Contains(third, strings.Repeat("n", 64)) {
		t.Fatalf("pending card's response lacks its note: %s", third)
	}
}
