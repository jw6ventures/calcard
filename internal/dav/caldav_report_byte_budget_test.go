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

// namesCountingEventRepo counts the events multiget reads by name, which is
// the work a byte ceiling exhausted part way through has to stop.
type namesCountingEventRepo struct {
	*fakeEventRepo
	namesRead int
}

func (r *namesCountingEventRepo) ReadBoundBodies(ctx context.Context, calendarID int64, aclPath string, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Event], error) {
	bodies, err := r.fakeEventRepo.ReadBoundBodies(ctx, calendarID, aclPath, refs, maxBytes)
	r.namesRead += bodies.Read
	return bodies, err
}

// largeEventServer serves calendar 1 holding events objects, each built from
// lines plus a DESCRIPTION of descriptionBytes octets.
func largeEventServer(t testing.TB, cfg *config.Config, events, descriptionBytes int, lines ...string) (*DavServer, *namesCountingEventRepo) {
	t.Helper()
	tombstones := &fakeDeletedResourceRepo{}
	repo := &namesCountingEventRepo{fakeEventRepo: &fakeEventRepo{events: make(map[string]*store.Event, events), tombstones: tombstones}}
	description := "DESCRIPTION:" + strings.Repeat("x", descriptionBytes)
	for id := int64(1); id <= int64(events); id++ {
		uid := fmt.Sprintf("event-%05d", id)
		body := append([]string{"DTSTART:20240101T090000Z", "DTEND:20240101T100000Z", description}, lines...)
		repo.events["1:"+uid] = &store.Event{
			ID:           id,
			CalendarID:   1,
			UID:          uid,
			ResourceName: uid,
			ETag:         "e",
			LastModified: limitsFixtureModified,
			RawICAL:      buildCalendarObject(buildVEvent(uid, body...)),
		}
	}
	h := NewDavServer(Options{Config: cfg, Store: &store.Store{
		Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: limitsFixtureModified, CTag: 1}, Editor: true},
		}},
		Events:           repo,
		DeletedResources: tombstones,
	}})
	return h, repo
}

const calendarDataAllQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`

func calendarMultigetBody(hrefs int, prop string) string {
	var body strings.Builder
	body.WriteString(`<?xml version="1.0" encoding="utf-8"?>` + "\n")
	body.WriteString(`<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">`)
	body.WriteString(`<D:prop>` + prop + `</D:prop>`)
	for id := 1; id <= hrefs; id++ {
		fmt.Fprintf(&body, `<D:href>/dav/calendars/1/event-%05d.ics</D:href>`, id)
	}
	body.WriteString(`</C:calendar-multiget>`)
	return body.String()
}

// A calendar-query whose matching events carry more calendar data than the
// multistatus byte ceiling answers the encoder's 507, and stops reading and
// projecting objects once what it has built is past the ceiling, rather than
// building every match first. It still counts the matches on the pages that
// follow, from their metadata, so a match set past the limit would answer
// the §7.8 postcondition instead.
func TestCalendarQueryStopsReadingObjectsOnceCalendarDataPassesTheByteCeiling(t *testing.T) {
	h, repo := largeEventServer(t, byteBudgetConfig(64*1024), 600, 2000)

	rr := limitsReportRequest(t, h, calendarDataAllQueryBody)

	assertBareInsufficientStorage(t, rr)
	if repo.namesRead > multistatusPageSize {
		t.Fatalf("objects read = %d, want at most one page of %d: the query read on past the byte ceiling", repo.namesRead, multistatusPageSize)
	}
	assertBoundedBodyBatches(t, repo.bodyBatchBytes, 64*1024)
}

// The ceiling counts the calendar data as it is emitted: an expanded
// recurrence set (RFC 4791 §9.6.5) can be many times the stored object, and a
// query whose expansions pass the ceiling stops reading objects on the first
// page even though the stored objects of the whole collection would fit.
func TestCalendarQueryChargesExpandedCalendarData(t *testing.T) {
	h, repo := largeEventServer(t, byteBudgetConfig(128*1024), 600, 100, "RRULE:FREQ=DAILY;COUNT=30")

	rr := limitsReportRequest(t, h, `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data><C:expand start="20240101T000000Z" end="20240301T000000Z"/></C:calendar-data></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`)

	assertBareInsufficientStorage(t, rr)
	if repo.namesRead > multistatusPageSize {
		t.Fatalf("objects read = %d, want at most one page of %d: the query charged less than the expanded data it built", repo.namesRead, multistatusPageSize)
	}
}

// calendar-multiget owes a response per href, so a multiget whose events
// together pass the byte ceiling is refused with 507, and the events past the
// point it is known not to fit are neither read nor projected.
func TestCalendarMultiGetStopsReadingOnceCalendarDataPassesTheByteCeiling(t *testing.T) {
	h, repo := largeEventServer(t, byteBudgetConfig(64*1024), 600, 2000)

	rr := limitsReportRequest(t, h, calendarMultigetBody(600, `<D:getetag/><C:calendar-data/>`))

	assertBareInsufficientStorage(t, rr)
	if repo.namesRead > multistatusPageSize {
		t.Fatalf("events read by name = %d, want at most one page of %d", repo.namesRead, multistatusPageSize)
	}
}

// The ceiling counts what the answer carries: a calendar REPORT builds each
// response with its calendar data, but data the client did not ask for is
// never sent, so events far larger together than the ceiling are answered in
// full when only their entity tags are requested.
func TestCalendarReportsWithoutCalendarDataIgnoreObjectSize(t *testing.T) {
	h, _ := largeEventServer(t, byteBudgetConfig(16*1024), 20, 4000)
	withoutData := []struct {
		name string
		body string
	}{
		{name: "calendar-query", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`},
		{name: "calendar-multiget", body: calendarMultigetBody(20, `<D:getetag/>`)},
	}
	for _, tc := range withoutData {
		t.Run(tc.name, func(t *testing.T) {
			ms := decodeMultistatus(t, limitsReportRequest(t, h, tc.body))
			if len(ms.Responses) != 20 {
				t.Fatalf("responses = %d, want 20", len(ms.Responses))
			}
		})
	}

	assertBareInsufficientStorage(t, limitsReportRequest(t, h, calendarDataAllQueryBody))
}

// calendar-query reads one match past the response limit to learn the limit
// is exceeded, and that match is never sent. It must not count against the
// byte ceiling: the answer is the RFC 4791 §7.8 postcondition, not the
// encoder's 507.
func TestCalendarQueryLookaheadPastTheResponseLimitIsNotCharged(t *testing.T) {
	// Each event's calendar data is about 4.2 KB: two fit within 11,000 bytes
	// and three do not.
	cfg := byteBudgetConfig(11000)
	cfg.DAV.MaxMultistatusResponses = 2
	h, _ := largeEventServer(t, cfg, 3, 4000)

	rr := limitsReportRequest(t, h, calendarDataAllQueryBody)

	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "number-of-matches-within-limits") {
		t.Fatalf("status = %d, want 403 number-of-matches-within-limits; body: %s", rr.Code, rr.Body.String())
	}
}

// A sync-collection page stops projecting events once what it has built is
// past the ceiling, so fitSyncPage reads a smaller page instead of the page
// being built whole; without calendar data the same page is built in full.
func TestCalendarSyncPageStopsBuildingOncePastTheByteCeiling(t *testing.T) {
	h, _ := largeEventServer(t, byteBudgetConfig(16*1024), 40, 2000)
	ctx := context.Background()
	cal, err := h.store.Calendars.GetAccessible(ctx, 1, 1)
	if err != nil || cal == nil {
		t.Fatalf("calendar = %v, %v", cal, err)
	}
	position, err := parseStoredSyncPosition("", "cal", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		prop *reportProp
		// built is how many responses the page may hold: with calendar data
		// the ~2.2 KB events pass 16 KB after a handful; without it all 40
		// and the collection's own response are built.
		built func(n int) bool
	}{
		{name: "calendar-data", prop: &reportProp{CalendarData: &calendarDataEl{}}, built: func(n int) bool { return n <= 10 }},
		{name: "getetag only", prop: &reportProp{}, built: func(n int) bool { return n == 41 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := reportRequest{Prop: tc.prop}
			req := calendarReportRequest{
				user:           &store.User{ID: 1},
				cal:            cal,
				collectionPath: "/dav/calendars/1/",
				projection:     newCalendarDataProjection(reportCalendarData(report), floatingZone{}),
			}
			responses, _, err := h.calendarSyncPage(ctx, req, report, position, 40)
			built := len(responses)
			var overflow *syncPageOverflow
			if errors.As(err, &overflow) {
				built = overflow.fitted
			} else if err != nil {
				t.Fatal(err)
			}
			if !tc.built(built) {
				t.Fatalf("page built %d responses", built)
			}
		})
	}
}

// A sync-collection page of large events past the ceiling is read again with
// fewer changes, and the walk still reports every event, each page within the
// ceiling.
func TestCalendarSyncCollectionOfLargeEventsPagesPastTheByteLimit(t *testing.T) {
	body := func(token string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:sync-token>` + token +
			`</D:sync-token><D:prop><D:getetag/><C:calendar-data/></D:prop></D:sync-collection>`
	}
	cfg := byteBudgetConfig(16 * 1024)
	h, _ := largeEventServer(t, cfg, 40, 2000)
	walk := walkSync(t, func(token string) *httptest.ResponseRecorder {
		return limitsReportRequest(t, h, body(token))
	}, "/dav/calendars/1/", "", 40)

	if walk.present() != 40 || walk.pages < 4 {
		t.Fatalf("pages = %d, present = %d, want at least 4 pages reporting all 40", walk.pages, walk.present())
	}
	for i, size := range walk.sizes {
		if size > cfg.DAV.MaxMultistatusBytes {
			t.Fatalf("page %d encodes to %d bytes, past the %d-byte ceiling", i+1, size, cfg.DAV.MaxMultistatusBytes)
		}
	}
}
