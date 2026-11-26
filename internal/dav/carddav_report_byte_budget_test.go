package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// namesCountingContactRepo counts the contacts multiget reads by name, which
// is the work a byte ceiling exhausted part way through has to stop.
type namesCountingContactRepo struct {
	*fakeContactRepo
	namesRead int
}

func (r *namesCountingContactRepo) ReadBoundBodies(ctx context.Context, addressBookID int64, aclPath string, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Contact], error) {
	bodies, err := r.fakeContactRepo.ReadBoundBodies(ctx, addressBookID, aclPath, refs, maxBytes)
	r.namesRead += bodies.Read
	return bodies, err
}

// largeCardServer serves address book 5 holding contacts vCard 3.0 cards, each
// carrying a NOTE of noteBytes octets.
func largeCardServer(cfg *config.Config, contacts, noteBytes int) (*DavServer, *namesCountingContactRepo) {
	repo := &namesCountingContactRepo{fakeContactRepo: &fakeContactRepo{contacts: make(map[string]*store.Contact, contacts)}}
	note := "NOTE:" + strings.Repeat("x", noteBytes)
	for id := int64(1); id <= int64(contacts); id++ {
		uid := fmt.Sprintf("contact-%05d", id)
		repo.contacts["5:"+uid] = &store.Contact{
			ID:            id,
			AddressBookID: 5,
			UID:           uid,
			ResourceName:  uid,
			ETag:          "e",
			LastModified:  limitsFixtureModified,
			RawVCard:      buildVCard("3.0", "UID:"+uid, "FN:Person "+uid, note),
		}
	}
	h := NewDavServer(Options{Config: cfg, Store: &store.Store{
		AddressBooks: &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: limitsFixtureModified, CTag: 1},
		}},
		Contacts:         repo,
		DeletedResources: &fakeDeletedResourceRepo{},
	}})
	return h, repo
}

func byteBudgetConfig(maxBytes int) *config.Config {
	cfg := &config.Config{}
	cfg.DAV.MaxMultistatusResponses = defaultMaxMultistatusResponses
	cfg.DAV.MaxMultistatusBytes = maxBytes
	return cfg
}

const addressDataQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <card:filter/>
</card:addressbook-query>`

func addressDataMultigetBody(hrefs int) string {
	var body strings.Builder
	body.WriteString(`<?xml version="1.0" encoding="utf-8"?>` + "\n")
	body.WriteString(`<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">`)
	body.WriteString(`<D:prop><D:getetag/><card:address-data content-type="text/vcard" version="4.0"/></D:prop>`)
	for id := 1; id <= hrefs; id++ {
		fmt.Fprintf(&body, `<D:href>/dav/addressbooks/5/contact-%05d.vcf</D:href>`, id)
	}
	body.WriteString(`</card:addressbook-multiget>`)
	return body.String()
}

func assertBareInsufficientStorage(t *testing.T, rr *httptest.ResponseRecorder) {
	t.Helper()
	if rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507; body: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "multistatus") {
		t.Fatalf("over-ceiling report returned a partial multistatus: %s", rr.Body.String())
	}
}

// An addressbook-query whose matching cards carry more address data than the
// multistatus byte ceiling answers the encoder's 507, and stops reading the
// collection once what it has built is past the ceiling, rather than building
// every match first.
func TestAddressBookQueryStopsReadingOnceAddressDataPassesTheByteCeiling(t *testing.T) {
	h, repo := largeCardServer(byteBudgetConfig(64*1024), 600, 2000)

	rr := cardLimitsReportRequest(t, h, addressDataQueryBody)

	assertBareInsufficientStorage(t, rr)
	if repo.pageLookupCount != 1 {
		t.Fatalf("page lookups = %d, want 1: the query read on past the byte ceiling", repo.pageLookupCount)
	}
}

// addressbook-multiget owes a response per href, so a multiget whose cards
// together pass the byte ceiling is refused with 507, and the cards past the
// point it is known not to fit are neither read nor converted.
func TestAddressBookMultiGetStopsReadingOnceAddressDataPassesTheByteCeiling(t *testing.T) {
	h, repo := largeCardServer(byteBudgetConfig(64*1024), 600, 2000)

	rr := cardLimitsReportRequest(t, h, addressDataMultigetBody(600))

	assertBareInsufficientStorage(t, rr)
	if repo.namesRead > multistatusPageSize {
		t.Fatalf("contacts read by name = %d, want at most one page of %d", repo.namesRead, multistatusPageSize)
	}
}

// The ceiling counts what the answer carries: address data the client did not
// ask for is never sent, so cards far larger together than the ceiling are
// answered in full when only their entity tags are requested.
func TestAddressBookReportsWithoutAddressDataIgnoreCardSize(t *testing.T) {
	h, _ := largeCardServer(byteBudgetConfig(16*1024), 20, 4000)
	etagsOnly := []struct {
		name string
		body string
	}{
		{name: "addressbook-query", body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter/>
</card:addressbook-query>`},
		{name: "addressbook-multiget", body: cardMultigetBody(20)},
	}
	for _, tc := range etagsOnly {
		t.Run(tc.name, func(t *testing.T) {
			ms := decodeMultistatus(t, cardLimitsReportRequest(t, h, tc.body))
			if len(ms.Responses) != 20 {
				t.Fatalf("responses = %d, want 20", len(ms.Responses))
			}
		})
	}

	assertBareInsufficientStorage(t, cardLimitsReportRequest(t, h, addressDataQueryBody))
}

// A CARDDAV:limit answer reads one match past the limit to learn it truncated,
// and that match is never sent. It must not count against the ceiling: the
// answer that fits is the limited matches and the RFC 6352 §8.6.2 marker.
func TestAddressBookQueryLookaheadPastTheClientLimitIsNotCharged(t *testing.T) {
	// Each card's address data is about 4.1 KB: two fit within 11,000 bytes
	// with their XML, and three do not.
	h, _ := largeCardServer(byteBudgetConfig(11000), 3, 4000)

	rr := cardLimitsReportRequest(t, h, `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <card:filter/>
  <card:limit><card:nresults>2</card:nresults></card:limit>
</card:addressbook-query>`)

	ms := decodeMultistatus(t, rr)
	if len(ms.Responses) != 3 {
		t.Fatalf("responses = %d, want two matches and the truncation marker", len(ms.Responses))
	}
	assertTruncationMarker(t, ms, "/dav/addressbooks/5/")
}

// A sync-collection page whose address data passes the ceiling is read again
// with fewer changes, as a calendar's is, and every page the walk answers fits.
func TestAddressBookSyncCollectionPagesPastTheByteLimit(t *testing.T) {
	body := func(token string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav"><D:sync-token>` + token +
			`</D:sync-token><D:prop><D:getetag/><card:address-data/></D:prop></D:sync-collection>`
	}
	unbounded, _ := largeCardServer(byteBudgetConfig(defaultMaxMultistatusBytes), 40, 1000)
	whole := limitsAddressBookReport(t, unbounded, body(""))
	if whole.Code != http.StatusMultiStatus {
		t.Fatalf("unbounded sync = %d: %s", whole.Code, whole.Body.String())
	}

	cfg := byteBudgetConfig(whole.Body.Len() / 4)
	h, _ := largeCardServer(cfg, 40, 1000)
	walk := walkSync(t, func(token string) *httptest.ResponseRecorder {
		return limitsAddressBookReport(t, h, body(token))
	}, "/dav/addressbooks/5/", "", 40)

	if walk.present() != 40 || walk.pages < 4 {
		t.Fatalf("pages = %d, present = %d, want at least 4 pages reporting all 40", walk.pages, walk.present())
	}
	for i, size := range walk.sizes {
		if size > cfg.DAV.MaxMultistatusBytes {
			t.Fatalf("page %d encodes to %d bytes, past the %d-byte ceiling", i+1, size, cfg.DAV.MaxMultistatusBytes)
		}
	}

	tiny, _ := largeCardServer(byteBudgetConfig(600), 3, 1000)
	assertBareInsufficientStorage(t, limitsAddressBookReport(t, tiny, body("")))
}

// Converting a card to the vCard version a REPORT asks for runs under the
// request's context, so a report whose client has gone converts nothing more.
func TestAddressBookQueryConversionStopsWithTheRequestContext(t *testing.T) {
	h, _ := largeCardServer(byteBudgetConfig(defaultMaxMultistatusBytes), 3, 10)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	book := &store.AddressBook{ID: 5, UserID: 1, Name: "Contacts"}

	_, err := h.addressBookQuery(ctx, &store.User{ID: 1}, book, "/dav/addressbooks/5", nil, nil,
		&addressDataQuery{ContentType: "text/vcard", Version: "4.0"}, nil)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("addressBookQuery() error = %v, want context.Canceled", err)
	}
}
