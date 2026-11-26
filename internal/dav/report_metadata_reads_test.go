package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

const (
	entityTagQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`
	entityTagCardQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter/>
</card:addressbook-query>`
)

// initialSyncBody is a sync-collection from the start of the change stream
// selecting prop, with extra between the token and the selection.
func initialSyncBody(prop, extra string) string {
	return `<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:card="urn:ietf:params:xml:ns:carddav"><D:sync-token></D:sync-token>` +
		extra + `<D:prop>` + prop + `</D:prop></D:sync-collection>`
}

// A calendar REPORT asking for entity tags alone answers every resource from
// metadata: no stored object is read, by page, by name or through the change
// stream, and no dead property is read for a selection that names none.
func TestCalendarReportsOfEntityTagsReadNoObjects(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		responses int
	}{
		{name: "calendar-query", body: entityTagQueryBody, responses: 300},
		{name: "calendar-multiget", body: calendarMultigetBody(300, `<D:getetag/>`), responses: 300},
		{name: "sync-collection", body: initialSyncBody(`<D:getetag/>`, ""), responses: 301},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, repo := largeEventServer(t, byteBudgetConfig(defaultMaxMultistatusBytes), 300, 1000)
			dead := &fakeDeadPropertyRepo{}
			h.store.DeadProperties = dead

			ms := decodeMultistatus(t, limitsReportRequest(t, h, tc.body))

			if len(ms.Responses) != tc.responses {
				t.Fatalf("responses = %d, want %d", len(ms.Responses), tc.responses)
			}
			if repo.bodyPageLookupCount != 0 || len(repo.bodyBatchBytes) != 0 || repo.resourceLookupCount != 0 {
				t.Fatalf("object reads: %d pages, %d by name, %d single; want none", repo.bodyPageLookupCount, len(repo.bodyBatchBytes), repo.resourceLookupCount)
			}
			if repo.metadataLookupCount == 0 {
				t.Fatal("no metadata read answered the report")
			}
			if dead.listCalls != 0 {
				t.Fatalf("dead property reads = %d, want none for DAV:getetag", dead.listCalls)
			}
		})
	}
}

// Dead properties are read only when the selection names one the server does
// not define, and the stored value is then answered.
func TestCalendarQueryReadsDeadPropertiesOnlyWhenNamed(t *testing.T) {
	h, _ := largeEventServer(t, byteBudgetConfig(defaultMaxMultistatusBytes), 3, 10)
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/1/event-00002": {
			"urn:test\x00note": {ResourcePath: "/dav/calendars/1/event-00002", NamespaceURI: "urn:test", LocalName: "note", InnerXML: "kept"},
		},
	}}
	h.store.DeadProperties = dead
	query := func(prop string) davMultistatus {
		return decodeMultistatus(t, limitsReportRequest(t, h, `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:test">
  <D:prop>`+prop+`</D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`))
	}

	query(`<D:getetag/><D:getcontenttype/><D:resourcetype/>`)
	if dead.listCalls != 0 {
		t.Fatalf("dead property reads = %d for live properties alone, want none", dead.listCalls)
	}
	ms := query(`<D:getetag/><X:note/>`)
	if dead.listCalls != 1 {
		t.Fatalf("dead property reads = %d, want one batch", dead.listCalls)
	}
	ms.responseForHref(t, "/dav/calendars/1/event-00002.ics").assertPropValue(t, xml.Name{Space: "urn:test", Local: "note"}, http.StatusOK, "kept")
	ms.responseForHref(t, "/dav/calendars/1/event-00001.ics").assertPropStatus(t, xml.Name{Space: "urn:test", Local: "note"}, http.StatusNotFound)
}

// A sync-collection page may report thousands of changes. Its members are
// read without their objects, and the objects it sends are read in batches no
// larger than the byte ceiling, stopping -- with the overflow that has
// fitSyncPage read a smaller page -- once what was built passes it.
func TestCalendarSyncPageReadsObjectsInBoundedBatches(t *testing.T) {
	const ceiling = 64 * 1024
	h, repo := largeEventServer(t, byteBudgetConfig(ceiling), 600, 2000)
	ctx := context.Background()
	cal, err := h.store.Calendars.GetAccessible(ctx, 1, 1)
	if err != nil || cal == nil {
		t.Fatalf("calendar = %v, %v", cal, err)
	}
	position, err := parseStoredSyncPosition("", "cal", 1)
	if err != nil {
		t.Fatal(err)
	}
	report := reportRequest{Prop: &reportProp{CalendarData: &calendarDataEl{}}}
	req := calendarReportRequest{
		user:           &store.User{ID: 1},
		cal:            cal,
		collectionPath: "/dav/calendars/1/",
		projection:     newCalendarDataProjection(reportCalendarData(report), floatingZone{}),
		selector:       propertySelector{Prop: report.Prop},
	}

	_, _, err = h.calendarSyncPage(ctx, req, report, position, 600)
	var overflow *syncPageOverflow
	if !errors.As(err, &overflow) {
		t.Fatalf("calendarSyncPage() error = %v, want the page stopped at the byte ceiling", err)
	}

	assertBoundedBodyBatches(t, repo.bodyBatchBytes, ceiling)
	if overflow.fitted < 2 || overflow.fitted >= 600 {
		t.Fatalf("page kept %d responses within the ceiling, want some and not all", overflow.fitted)
	}
}

// assertBoundedBodyBatches checks that no read returned more than ceiling
// octets of bodies, and that the reads stopped within a batch of the ceiling.
func assertBoundedBodyBatches(t *testing.T, batches []int, ceiling int) {
	t.Helper()
	if len(batches) == 0 {
		t.Fatal("no bodies were read")
	}
	total := 0
	for i, size := range batches {
		if size > ceiling {
			t.Fatalf("body read %d returned %d octets, past the %d-octet batch bound", i+1, size, ceiling)
		}
		total += size
	}
	if total > 2*ceiling {
		t.Fatalf("body reads returned %d octets in all, want the reads stopped once the %d-octet ceiling was passed", total, ceiling)
	}
}

// A sync-collection with a large DAV:limit is answered, through pages read
// with bodies in bounded batches.
func TestCalendarSyncCollectionWithALargeLimitReadsObjectsInBoundedBatches(t *testing.T) {
	const ceiling = 64 * 1024
	h, repo := largeEventServer(t, byteBudgetConfig(ceiling), 600, 2000)

	ms := decodeMultistatus(t, limitsReportRequest(t, h, initialSyncBody(`<D:getetag/><C:calendar-data/>`, `<D:limit><D:nresults>9999</D:nresults></D:limit>`)))

	if len(ms.Responses) < 2 || len(ms.Responses) > 600 {
		t.Fatalf("responses = %d", len(ms.Responses))
	}
	if len(repo.bodyBatchBytes) == 0 {
		t.Fatal("no objects were read by name")
	}
	for i, size := range repo.bodyBatchBytes {
		if size > ceiling {
			t.Fatalf("body read %d returned %d octets, past the %d-octet batch bound", i+1, size, ceiling)
		}
	}
}

// rewritingEventRepo counts the reads of each event by name, and rewrites the
// event's entity tag after each body read -- and after each metadata read
// when afterMetadata is set -- as a client writing it between two reads
// would. A body read binds the version its metadata read decided, so a
// rewrite between those two is a change the report decides afresh; the
// rewrites here fall after the read the report answers from.
type rewritingEventRepo struct {
	*fakeEventRepo
	afterMetadata bool
	bodyReads     map[string]int
	metadataReads map[string]int
}

func newRewritingEventRepo(inner *fakeEventRepo, afterMetadata bool) *rewritingEventRepo {
	return &rewritingEventRepo{fakeEventRepo: inner, afterMetadata: afterMetadata, bodyReads: map[string]int{}, metadataReads: map[string]int{}}
}

func (r *rewritingEventRepo) ReadBoundBodies(ctx context.Context, calendarID int64, aclPath string, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Event], error) {
	bodies, err := r.fakeEventRepo.ReadBoundBodies(ctx, calendarID, aclPath, refs, maxBytes)
	r.rewrite(calendarID, refNames(refs[:bodies.Read]), r.bodyReads, true)
	return bodies, err
}

func (r *rewritingEventRepo) ListMetadataByResourceNames(ctx context.Context, calendarID int64, names []string) ([]store.Event, error) {
	events, err := r.fakeEventRepo.ListMetadataByResourceNames(ctx, calendarID, names)
	r.rewrite(calendarID, names, r.metadataReads, r.afterMetadata)
	return events, err
}

func (r *rewritingEventRepo) rewrite(calendarID int64, names []string, reads map[string]int, write bool) {
	for _, name := range names {
		reads[name]++
		if event := r.events[r.key(calendarID, name)]; event != nil && write {
			event.ETag = fmt.Sprintf("rewritten-%d-%d", r.bodyReads[name], r.metadataReads[name])
		}
	}
}

// refNames lists the resource names refs name.
func refNames(refs []store.MemberBodyRef) []string {
	names := make([]string, len(refs))
	for i := range refs {
		names[i] = refs[i].ResourceName
	}
	return names
}

// propText is the text of a property the response carries in its 200 propstat.
func propText(t *testing.T, resp davResponse, name xml.Name) string {
	t.Helper()
	element, status, ok := resp.findProp(t, name)
	if !ok || status != http.StatusOK {
		t.Fatalf("response %v carries no 200 %s", resp.Hrefs, name.Local)
	}
	return element.Text
}

// RFC 4791 §7.9 owes a response per href. An href named again past the first
// batch of hrefs is answered from the one read of its resource: it is not read
// again, and both responses carry the same entity tag even when the resource
// is written between the batches.
func TestCalendarMultiGetAnswersARepeatedHrefFromOneRead(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prop     string
		withData bool
	}{
		{name: "calendar-data", prop: `<D:getetag/><C:calendar-data/>`, withData: true},
		{name: "getetag only", prop: `<D:getetag/>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, fake := largeEventServer(t, byteBudgetConfig(defaultMaxMultistatusBytes), 300, 10)
			repo := newRewritingEventRepo(fake.fakeEventRepo, !tc.withData)
			h.store.Events = repo
			body := strings.Replace(calendarMultigetBody(300, tc.prop), `</C:calendar-multiget>`,
				`<D:href>/dav/calendars/1/event-00001.ics</D:href></C:calendar-multiget>`, 1)

			ms := decodeMultistatus(t, limitsReportRequest(t, h, body))

			if len(ms.Responses) != 301 {
				t.Fatalf("responses = %d, want one per href", len(ms.Responses))
			}
			first, again := ms.Responses[0], ms.Responses[300]
			first.assertHref(t, "/dav/calendars/1/event-00001.ics")
			again.assertHref(t, "/dav/calendars/1/event-00001.ics")
			etag := xml.Name{Space: "DAV:", Local: "getetag"}
			if propText(t, first, etag) != propText(t, again, etag) {
				t.Fatalf("one resource answered with entity tags %q and %q", propText(t, first, etag), propText(t, again, etag))
			}
			if repo.metadataReads["event-00001"] != 1 {
				t.Fatalf("event-00001 metadata read %d times, want once", repo.metadataReads["event-00001"])
			}
			wantBodyReads := 0
			if tc.withData {
				wantBodyReads = 1
				data := xml.Name{Space: namespaceCalDAV, Local: "calendar-data"}
				if propText(t, first, data) == "" || propText(t, first, data) != propText(t, again, data) {
					t.Fatal("the repeated href's calendar data differs from the first")
				}
			}
			if repo.bodyReads["event-00001"] != wantBodyReads {
				t.Fatalf("event-00001 object read %d times, want %d", repo.bodyReads["event-00001"], wantBodyReads)
			}
		})
	}
}

// RFC 4791 §7.8 refuses a calendar-query whose matches pass the server's
// limit with DAV:number-of-matches-within-limits, and that answer holds
// whatever the matches would encode to: a first page that already shows the
// limit passed answers 403, not the 507 its first response's size would.
func TestCalendarQueryPastTheMatchLimitAnswers403BeforeTheByteCeiling(t *testing.T) {
	for _, tc := range []struct {
		name   string
		filter string
	}{
		{name: "matched without objects", filter: `<C:comp-filter name="VCALENDAR"/>`},
		{name: "matched by object", filter: `<C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Each event's calendar data is about 4.2 KB, past the whole
			// 3,000-byte ceiling on its own.
			cfg := byteBudgetConfig(3000)
			cfg.DAV.MaxMultistatusResponses = 2
			h, _ := largeEventServer(t, cfg, 3, 4000)

			rr := limitsReportRequest(t, h, `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter>`+tc.filter+`</C:filter>
</C:calendar-query>`)

			if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "number-of-matches-within-limits") {
				t.Fatalf("status = %d, want 403 number-of-matches-within-limits; body: %s", rr.Code, rr.Body.String())
			}
		})
	}
}

// An addressbook REPORT asking for entity tags alone answers every card from
// metadata, as a calendar REPORT does.
func TestAddressBookReportsOfEntityTagsReadNoBodies(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		responses int
	}{
		{name: "addressbook-query", body: entityTagCardQueryBody, responses: 300},
		{name: "addressbook-multiget", body: cardMultigetBody(300), responses: 300},
		{name: "sync-collection", body: initialSyncBody(`<D:getetag/>`, ""), responses: 301},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, repo := largeCardServer(byteBudgetConfig(defaultMaxMultistatusBytes), 300, 1000)
			dead := &fakeDeadPropertyRepo{}
			h.store.DeadProperties = dead

			ms := decodeMultistatus(t, cardLimitsReportRequest(t, h, tc.body))

			if len(ms.Responses) != tc.responses {
				t.Fatalf("responses = %d, want %d", len(ms.Responses), tc.responses)
			}
			if repo.bodyPageLookupCount != 0 || len(repo.bodyBatchBytes) != 0 || repo.resourceLookupCount != 0 {
				t.Fatalf("body reads: %d pages, %d by name, %d single; want none", repo.bodyPageLookupCount, len(repo.bodyBatchBytes), repo.resourceLookupCount)
			}
			if repo.metadataLookupCount == 0 {
				t.Fatal("no metadata read answered the report")
			}
			if dead.listCalls != 0 {
				t.Fatalf("dead property reads = %d, want none for DAV:getetag", dead.listCalls)
			}
		})
	}
}

// An addressbook-query whose prop-filter judges every card reads their bodies
// in bounded batches and keeps none of them when address data is not asked
// for.
func TestAddressBookQueryJudgesCardsInBoundedBodyBatches(t *testing.T) {
	const ceiling = 64 * 1024
	h, repo := largeCardServer(byteBudgetConfig(ceiling), 300, 1000)

	ms := decodeMultistatus(t, cardLimitsReportRequest(t, h, `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter><card:prop-filter name="FN"><card:text-match>Person</card:text-match></card:prop-filter></card:filter>
</card:addressbook-query>`))

	if len(ms.Responses) != 300 {
		t.Fatalf("responses = %d, want 300", len(ms.Responses))
	}
	if repo.bodyPageLookupCount != 0 || len(repo.bodyBatchBytes) < 2 {
		t.Fatalf("pages read with bodies = %d, body batches = %d; want none and the bodies read by name in batches", repo.bodyPageLookupCount, len(repo.bodyBatchBytes))
	}
	for i, size := range repo.bodyBatchBytes {
		if size > ceiling {
			t.Fatalf("body read %d returned %d octets, past the %d-octet batch bound", i+1, size, ceiling)
		}
	}
	if _, _, ok := ms.Responses[0].findProp(t, xml.Name{Space: namespaceCardDAV, Local: "address-data"}); ok {
		t.Fatal("a response carries address data the request did not ask for")
	}
}

// An addressbook sync-collection page reads the cards it sends in batches no
// larger than the byte ceiling, stopping -- with the overflow that has
// fitSyncPage read a smaller page -- once what was built passes it.
func TestAddressBookSyncPageReadsBodiesInBoundedBatches(t *testing.T) {
	const ceiling = 64 * 1024
	h, repo := largeCardServer(byteBudgetConfig(ceiling), 600, 2000)
	book := &store.AddressBook{ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: limitsFixtureModified, CTag: 1}
	position, err := parseStoredSyncPosition("", "card", 5)
	if err != nil {
		t.Fatal(err)
	}
	report := reportRequest{Prop: &reportProp{AddressData: &addressDataQuery{}}}

	_, _, err = h.addressBookSyncPage(context.Background(), &store.User{ID: 1}, book, "/dav/principals/1/", "/dav/addressbooks/5", report, position, 600)
	var overflow *syncPageOverflow
	if !errors.As(err, &overflow) {
		t.Fatalf("addressBookSyncPage() error = %v, want the page stopped at the byte ceiling", err)
	}

	assertBoundedBodyBatches(t, repo.bodyBatchBytes, ceiling)
	if overflow.fitted < 2 || overflow.fitted >= 600 {
		t.Fatalf("page kept %d responses within the ceiling, want some and not all", overflow.fitted)
	}
}

// rewritingContactRepo is rewritingEventRepo for contacts.
type rewritingContactRepo struct {
	*fakeContactRepo
	afterMetadata bool
	bodyReads     map[string]int
	metadataReads map[string]int
}

func (r *rewritingContactRepo) ReadBoundBodies(ctx context.Context, bookID int64, aclPath string, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Contact], error) {
	bodies, err := r.fakeContactRepo.ReadBoundBodies(ctx, bookID, aclPath, refs, maxBytes)
	r.rewrite(bookID, refNames(refs[:bodies.Read]), r.bodyReads, true)
	return bodies, err
}

func (r *rewritingContactRepo) ListMetadataByResourceNames(ctx context.Context, bookID int64, names []string) ([]store.Contact, error) {
	contacts, err := r.fakeContactRepo.ListMetadataByResourceNames(ctx, bookID, names)
	r.rewrite(bookID, names, r.metadataReads, r.afterMetadata)
	return contacts, err
}

func (r *rewritingContactRepo) rewrite(bookID int64, names []string, reads map[string]int, write bool) {
	for _, name := range names {
		reads[name]++
		if contact := r.contacts[r.key(bookID, name)]; contact != nil && write {
			contact.ETag = fmt.Sprintf("rewritten-%d-%d", r.bodyReads[name], r.metadataReads[name])
		}
	}
}

// RFC 6352 §8.7 owes a response per href, and an href named again past the
// first batch is answered from the one read of its card, as a calendar
// multiget answers it.
func TestAddressBookMultiGetAnswersARepeatedHrefFromOneRead(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prop     string
		withData bool
	}{
		{name: "address-data", prop: `<D:getetag/><card:address-data/>`, withData: true},
		{name: "getetag only", prop: `<D:getetag/>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, fake := largeCardServer(byteBudgetConfig(defaultMaxMultistatusBytes), 300, 10)
			repo := &rewritingContactRepo{fakeContactRepo: fake.fakeContactRepo, afterMetadata: !tc.withData, bodyReads: map[string]int{}, metadataReads: map[string]int{}}
			h.store.Contacts = repo
			body := strings.Replace(cardMultigetBody(300), `<D:prop><D:getetag/></D:prop>`, `<D:prop>`+tc.prop+`</D:prop>`, 1)
			body = strings.Replace(body, `</card:addressbook-multiget>`,
				`<D:href>/dav/addressbooks/5/contact-00001.vcf</D:href></card:addressbook-multiget>`, 1)

			ms := decodeMultistatus(t, cardLimitsReportRequest(t, h, body))

			if len(ms.Responses) != 301 {
				t.Fatalf("responses = %d, want one per href", len(ms.Responses))
			}
			first, again := ms.Responses[0], ms.Responses[300]
			first.assertHref(t, "/dav/addressbooks/5/contact-00001.vcf")
			again.assertHref(t, "/dav/addressbooks/5/contact-00001.vcf")
			etag := xml.Name{Space: "DAV:", Local: "getetag"}
			if propText(t, first, etag) != propText(t, again, etag) {
				t.Fatalf("one card answered with entity tags %q and %q", propText(t, first, etag), propText(t, again, etag))
			}
			if repo.metadataReads["contact-00001"] != 1 {
				t.Fatalf("contact-00001 metadata read %d times, want once", repo.metadataReads["contact-00001"])
			}
			wantBodyReads := 0
			if tc.withData {
				wantBodyReads = 1
				data := xml.Name{Space: namespaceCardDAV, Local: "address-data"}
				if propText(t, first, data) == "" || propText(t, first, data) != propText(t, again, data) {
					t.Fatal("the repeated href's address data differs from the first")
				}
			}
			if repo.bodyReads["contact-00001"] != wantBodyReads {
				t.Fatalf("contact-00001 body read %d times, want %d", repo.bodyReads["contact-00001"], wantBodyReads)
			}
		})
	}
}
