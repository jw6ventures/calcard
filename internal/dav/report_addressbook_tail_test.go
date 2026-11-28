package dav

import (
	"context"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// An addressbook-query looking for one match past the response limit keeps
// the matches certain to reach the answer, charged, and at most one pending
// response past them, uncharged: the match after that only tells the query
// it is truncated (RFC 6352 §8.6.2), so it is counted without its response
// being built. Two uncharged responses of maximum size could otherwise be
// held at once.
func TestAddressBookQueryHoldsAtMostOnePendingTailResponse(t *testing.T) {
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
	if got := len(run.out.responses); got != maxResponses {
		t.Fatalf("built %d responses, want %d: %d certain and one pending tail", got, maxResponses, maxResponses-1)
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
