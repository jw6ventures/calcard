package dav

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// principalMatchServer serves user 1's calendar 5 with three events: "mine",
// whose urn:x delegate dead property names user 1's principal, "theirs",
// whose names user 2's, and "plain", which carries none.
func principalMatchServer() *DavServer {
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Work"}
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	for _, name := range []string{"mine", "theirs", "plain"} {
		events.events["5:"+name] = &store.Event{CalendarID: 5, UID: name, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(name)), ETag: name}
	}
	delegate := func(resource, principal string) map[string]store.DeadProperty {
		return map[string]store.DeadProperty{"urn:x\x00delegate": {
			ResourcePath: resource, NamespaceURI: "urn:x", LocalName: "delegate",
			InnerXML: `<D:href xmlns:D="DAV:">` + principal + `</D:href>`,
		}}
	}
	return NewDavServer(Options{Store: &store.Store{
		Users:     &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Owner"}}},
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:    events,
		DeadProperties: &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
			"/dav/calendars/5/mine":   delegate("/dav/calendars/5/mine", "/dav/principals/1/"),
			"/dav/calendars/5/theirs": delegate("/dav/calendars/5/theirs", "/dav/principals/2/"),
		}},
		ACLEntries: &fakeACLRepo{},
	}})
}

// RFC 3744 section 9.3: the self form matches the requester's own principal
// among the members of the Request-URI, and the principal-property form
// matches every member whose named property, live or dead, holds an href to
// the requester's principal.
func TestPrincipalMatchMatchesTheRequesterAmongTheMembers(t *testing.T) {
	const self = `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`
	principalProperty := func(property string) string {
		return `<D:principal-match xmlns:D="DAV:" xmlns:X="urn:x"><D:principal-property>` + property + `</D:principal-property></D:principal-match>`
	}
	tests := []struct {
		name, target, body string
		want               []string
	}{
		{"self among the principals", "/dav/principals/", self, []string{"/dav/principals/1/"}},
		{"self in a calendar", "/dav/calendars/5/", self, nil},
		{"principal-URL among the principals", "/dav/principals/", principalProperty("<D:principal-URL/>"), []string{"/dav/principals/1/"}},
		{"a dead property naming the requester", "/dav/calendars/5/", principalProperty("<X:delegate/>"), []string{"/dav/calendars/5/mine.ics"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalMatchServer(), &store.User{ID: 1, FullName: "Owner"}, "REPORT", tc.target, "0", tc.body)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			assertStrictMultistatus(t, rr.Body.Bytes(), nil)
			decodeMultistatus(t, rr).assertHrefs(t, tc.want...)
		})
	}
}

// RFC 3744 section 9.3 takes either DAV:self or one DAV:principal-property,
// and RFC 3253 section 3.6 refuses a report on a resource that does not
// support it with DAV:supported-report: principal-match is a collection
// report.
func TestPrincipalMatchRefusesMalformedRequests(t *testing.T) {
	tests := []struct {
		name, target, body string
		status             int
	}{
		{"self and principal-property", "/dav/calendars/5/", `<D:principal-match xmlns:D="DAV:"><D:self/><D:principal-property><D:owner/></D:principal-property></D:principal-match>`, http.StatusBadRequest},
		{"two properties", "/dav/calendars/5/", `<D:principal-match xmlns:D="DAV:"><D:principal-property><D:owner/><D:principal-URL/></D:principal-property></D:principal-match>`, http.StatusBadRequest},
		{"a calendar object", "/dav/calendars/5/mine.ics", `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`, http.StatusForbidden},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(principalMatchServer(), &store.User{ID: 1, FullName: "Owner"}, "REPORT", tc.target, "0", tc.body)
			if tc.status == http.StatusForbidden {
				assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
				return
			}
			if rr.Code != tc.status {
				t.Fatalf("REPORT = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
		})
	}
}

// delegateMembersServer is largeEventsServer with a urn:x delegate dead
// property on every member, naming user 1's principal on the odd ones and
// user 2's on the even ones, and a 4 KiB urn:x other no match compares.
func delegateMembersServer(count, size int) (*DavServer, *store.User, *fakeEventRepo, *fakeDeadPropertyRepo) {
	h, user, events := largeEventsServer(count, size)
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{}}
	for i := 1; i <= count; i++ {
		path := fmt.Sprintf("/dav/calendars/1/event-%03d", i)
		principal := "/dav/principals/2/"
		if i%2 == 1 {
			principal = "/dav/principals/1/"
		}
		dead.properties[path] = map[string]store.DeadProperty{
			"urn:x\x00delegate": {ResourcePath: path, NamespaceURI: "urn:x", LocalName: "delegate", InnerXML: `<D:href xmlns:D="DAV:">` + principal + `</D:href>`},
			"urn:x\x00other":    {ResourcePath: path, NamespaceURI: "urn:x", LocalName: "other", InnerXML: strings.Repeat("o", 4096)},
		}
	}
	h.store.DeadProperties = dead
	return h, user, events, dead
}

const delegateMatchBody = `<D:principal-match xmlns:D="DAV:" xmlns:X="urn:x"><D:principal-property><X:delegate/></D:principal-property><D:prop><D:getetag/></D:prop></D:principal-match>`

// principal-match (RFC 3744 §9.3) walks every member of the Request-URI at
// any depth but answers only the matches. It reads what matching compares --
// here the delegate property, and no member body or other dead property --
// builds only the matches, with only the properties requested, and charges
// them to the multistatus byte budget as it goes: past the ceiling it stops
// with 507 rather than walking the rest of the collection first.
func TestPrincipalMatchReadsOnlyWhatMatchingAndTheAnswerNeed(t *testing.T) {
	h, user, events, dead := delegateMembersServer(40, 16<<10)
	ms := decodeMultistatus(t, serveDirectAs(h, user, "REPORT", "/dav/calendars/1/", "0", delegateMatchBody))
	var want []string
	for i := 1; i <= 40; i += 2 {
		want = append(want, fmt.Sprintf("/dav/calendars/1/event-%03d.ics", i))
	}
	ms.assertHrefs(t, want...)
	match := ms.responseForHref(t, want[0])
	match.assertPropStatus(t, davQN("getetag"), http.StatusOK)
	if names := match.propNames(); len(names) != 1 {
		t.Errorf("match carries %v, want the requested getetag alone", names)
	}
	if len(events.bodyBatchBytes) != 0 || events.bodyPageLookupCount != 0 {
		t.Fatalf("member bodies read: %d body batches, %d pages with bodies; want metadata alone", len(events.bodyBatchBytes), events.bodyPageLookupCount)
	}
	delegate := []store.QName{{NamespaceURI: "urn:x", LocalName: "delegate"}}
	for i, names := range dead.selectedNames {
		if !slices.Equal(names, delegate) {
			t.Fatalf("dead property read %d selected %v, want only %v", i, names, delegate)
		}
	}
	if valueBytes := len(`<D:href xmlns:D="DAV:">/dav/principals/1/</D:href>`); dead.returnedBytes != 40*valueBytes {
		t.Fatalf("dead property values read = %d octets, want the 40 delegates alone (%d)", dead.returnedBytes, 40*valueBytes)
	}

	// Matches past the ceiling stop the walk at the first page of members.
	h, user, events, _ = delegateMembersServer(3*multistatusPageSize, 0)
	h.cfg = byteBudgetConfig(8 << 10)
	if rr := serveDirectAs(h, user, "REPORT", "/dav/calendars/1/", "0", delegateMatchBody); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 past the ceiling: %.300s", rr.Code, rr.Body.String())
	}
	if events.metadataLookupCount != 1 {
		t.Fatalf("member pages walked = %d, want the first alone", events.metadataLookupCount)
	}
}

// sharedDeniedMembersServer serves calendar 5, owned by user 9 and shared
// with user 1 for reading, holding count members of which user 1 is denied
// read on every one but the first (RFC 3744 §5.5 member ACEs).
func sharedDeniedMembersServer(count int) (*DavServer, *store.User, *fakeEventRepo) {
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	acl := &fakeACLRepo{}
	for i := 1; i <= count; i++ {
		name := fmt.Sprintf("event-%03d", i)
		events.events["5:"+name] = &store.Event{ID: int64(i), CalendarID: 5, UID: name, ResourceName: name, ETag: name, RawICAL: buildCalendarObject(buildVEvent(name))}
		if i > 1 {
			acl.entries = append(acl.entries, store.ACLEntry{ResourcePath: "/dav/calendars/5/" + name, PrincipalHref: "/dav/principals/1/", IsGrant: false, Privilege: "read"})
		}
	}
	shared := store.CalendarAccess{Calendar: store.Calendar{ID: 5, UserID: 9, Name: "Shared"}, Shared: true, Privileges: store.CalendarPrivileges{Read: true}, PrivilegesResolved: true}
	h := NewDavServer(Options{Store: &store.Store{
		Users:      &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Reader"}}},
		Calendars:  &fakeCalendarRepo{accessible: []store.CalendarAccess{shared}},
		Events:     events,
		ACLEntries: acl,
	}})
	return h, &store.User{ID: 1, PrimaryEmail: "reader@example.com"}, events
}

// The candidate row limit bounds the rows principal-match reads, not the
// members it may read of them: a member the requester is denied costs the
// walk its row as one it may read does. A shared calendar whose members are
// nearly all denied is refused with 507 once the rows read pass the limit,
// though few responses survive authorization, and is answered under a limit
// its rows fit.
func TestPrincipalMatchCountsDeniedMembersAgainstTheCandidateRowLimit(t *testing.T) {
	const members, limit = 600, 300
	const selfBody = `<D:principal-match xmlns:D="DAV:"><D:self/></D:principal-match>`
	h, user, events := sharedDeniedMembersServer(members)
	cfg := byteBudgetConfig(defaultMaxMultistatusBytes)
	cfg.DAV.MaxReportCandidateRows = limit
	h.cfg = cfg
	if rr := serveDirectAs(h, user, "REPORT", "/dav/calendars/5/", "0", selfBody); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 for %d member rows past a %d-row limit: %.300s", rr.Code, members, limit, rr.Body.String())
	}
	if pages := events.metadataLookupCount; pages > (limit+multistatusPageSize-1)/multistatusPageSize+1 {
		t.Fatalf("member pages read = %d, past the limit and one page", pages)
	}

	h, user, _ = sharedDeniedMembersServer(members)
	cfg = byteBudgetConfig(defaultMaxMultistatusBytes)
	cfg.DAV.MaxReportCandidateRows = members
	h.cfg = cfg
	decodeMultistatus(t, serveDirectAs(h, user, "REPORT", "/dav/calendars/5/", "0", selfBody)).assertHrefs(t)
}

// RFC 3744 §9.3 matches the members of the Request-URI, not the Request-URI
// itself, so a property the collection stores is never read: an empty
// calendar whose own delegate property is past the multistatus ceiling is
// answered with an empty multistatus.
func TestPrincipalMatchReadsNothingOfTheRequestURI(t *testing.T) {
	const maxBytes = 256 << 10
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Empty"}
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/5": {"urn:x\x00delegate": {ResourcePath: "/dav/calendars/5", NamespaceURI: "urn:x", LocalName: "delegate",
			InnerXML: `<D:href xmlns:D="DAV:">/dav/principals/1/</D:href>` + strings.Repeat(" ", maxBytes)}},
	}}
	h := NewDavServer(Options{Store: &store.Store{
		Users:          &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Owner"}}},
		Calendars:      &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:         &fakeEventRepo{events: map[string]*store.Event{}},
		DeadProperties: dead,
		ACLEntries:     &fakeACLRepo{},
	}})
	h.cfg = byteBudgetConfig(maxBytes)
	decodeMultistatus(t, serveDirectAs(h, &store.User{ID: 1}, "REPORT", "/dav/calendars/5/", "0", delegateMatchBody)).assertHrefs(t)
	if dead.returnedBytes != 0 {
		t.Fatalf("read %d octets of the Request-URI's own dead properties", dead.returnedBytes)
	}
}

// memberDataServer serves user 1's calendar 5 and address book 6, each
// holding the members "first" and "second", the cards stored as vCard 3.0.
func memberDataServer() (*DavServer, *store.User, *fakeEventRepo, *fakeContactRepo) {
	owner := &store.User{ID: 1, FullName: "Owner"}
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Work"}
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	book := store.AddressBook{ID: 6, UserID: 1, Name: "Contacts"}
	contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
	for i, name := range []string{"first", "second"} {
		events.events["5:"+name] = &store.Event{ID: int64(i + 1), CalendarID: 5, UID: name, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(name)), ETag: name}
		contacts.contacts["6:"+name] = &store.Contact{ID: int64(i + 1), AddressBookID: 6, UID: name, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+name, "FN:"+name), ETag: name}
	}
	h := NewDavServer(Options{Store: &store.Store{
		Users:        &aclReportUserRepo{users: map[int64]store.User{1: *owner}},
		Calendars:    &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:       events,
		AddressBooks: &fakeAddressBookRepo{books: map[int64]*store.AddressBook{6: &book}},
		Contacts:     contacts,
		ACLEntries:   &fakeACLRepo{},
	}})
	return h, owner, events, contacts
}

// RFC 3744 §9.3 answers each match with the properties DAV:prop names, the
// member data among them: principal-match on DAV:owner over a calendar or an
// address book the requester owns returns every member with its body under
// CALDAV:calendar-data (RFC 4791 §9.6) or CARDDAV:address-data (RFC 6352
// §10.4), though the walk that matched them read their metadata alone.
func TestPrincipalMatchReturnsTheMemberDataItsPropNames(t *testing.T) {
	const ownerMatch = `<D:principal-match xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:CR="urn:ietf:params:xml:ns:carddav">` +
		`<D:principal-property><D:owner/></D:principal-property><D:prop><D:getetag/>%s</D:prop></D:principal-match>`
	h, owner, events, contacts := memberDataServer()
	tests := []struct {
		name, target, data, extension string
		property                      xml.Name
		body                          func(name string) string
	}{
		{"calendar-data", "/dav/calendars/5/", "<C:calendar-data/>", ".ics", calQN("calendar-data"), func(name string) string { return events.events["5:"+name].RawICAL }},
		{"address-data", "/dav/addressbooks/6/", "<CR:address-data/>", ".vcf", qn(nsCardDAV, "address-data"), func(name string) string { return contacts.contacts["6:"+name].RawVCard }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(h, owner, "REPORT", tc.target, "0", fmt.Sprintf(ownerMatch, tc.data))
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, tc.target+"first"+tc.extension, tc.target+"second"+tc.extension)
			for _, name := range []string{"first", "second"} {
				match := ms.responseForHref(t, tc.target+name+tc.extension)
				match.assertPropValue(t, davQN("getetag"), http.StatusOK, `"`+name+`"`)
				data := match.assertPropStatus(t, tc.property, http.StatusOK)
				if got, want := strings.ReplaceAll(data.Text, "\r\n", "\n"), strings.ReplaceAll(tc.body(name), "\r\n", "\n"); strings.TrimSpace(got) != strings.TrimSpace(want) {
					t.Errorf("%s of %s = %q, want the stored body %q", tc.name, name, got, want)
				}
			}
		})
	}
}

// principal-match reads the bodies of the matched members alone, in batches
// capped at the report body batch, each charged to the multistatus byte
// budget before the next is read: matches past the ceiling stop it with 507
// a batch past the ceiling, not after reading every match.
func TestPrincipalMatchReadsTheBodiesOfTheMatchesAlone(t *testing.T) {
	const body = `<D:principal-match xmlns:D="DAV:" xmlns:X="urn:x" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
		`<D:principal-property><X:delegate/></D:principal-property><D:prop><C:calendar-data/></D:prop></D:principal-match>`
	h, user, events, _ := delegateMembersServer(40, 4<<10)
	ms := decodeMultistatus(t, serveDirectAs(h, user, "REPORT", "/dav/calendars/1/", "0", body))
	var want []string
	matchedBytes := 0
	for i := 1; i <= 40; i += 2 {
		want = append(want, fmt.Sprintf("/dav/calendars/1/event-%03d.ics", i))
		matchedBytes += len(events.events[fmt.Sprintf("1:event-%03d", i)].RawICAL)
	}
	ms.assertHrefs(t, want...)
	data := ms.responseForHref(t, want[0]).assertPropStatus(t, calQN("calendar-data"), http.StatusOK)
	if got, stored := strings.ReplaceAll(data.Text, "\r\n", "\n"), strings.ReplaceAll(events.events["1:event-001"].RawICAL, "\r\n", "\n"); strings.TrimSpace(got) != strings.TrimSpace(stored) {
		t.Fatalf("calendar-data = %.200q, want the stored body", got)
	}
	read := 0
	for _, batch := range events.bodyBatchBytes {
		read += batch
	}
	if read != matchedBytes || events.bodyPageLookupCount != 0 {
		t.Fatalf("bodies read = %d octets (%d pages with bodies), want the %d of the matches alone", read, events.bodyPageLookupCount, matchedBytes)
	}

	const maxBytes = 32 << 10
	h, user, events, _ = delegateMembersServer(3*multistatusPageSize, 4<<10)
	h.cfg = byteBudgetConfig(maxBytes)
	if rr := serveDirectAs(h, user, "REPORT", "/dav/calendars/1/", "0", body); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 past the ceiling: %.300s", rr.Code, rr.Body.String())
	}
	read = 0
	for _, batch := range events.bodyBatchBytes {
		if batch > h.reportBodyBatchBytes() {
			t.Fatalf("body batch of %d octets, past the %d-octet cap", batch, h.reportBodyBatchBytes())
		}
		read += batch
	}
	if read > 2*maxBytes {
		t.Fatalf("bodies read = %d octets, want at most a batch past the %d-octet ceiling", read, maxBytes)
	}
}

const ownerMatchWithProp = `<D:principal-match xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:CR="urn:ietf:params:xml:ns:carddav">` +
	`<D:principal-property><D:owner/></D:principal-property><D:prop><D:getetag/>%s</D:prop></D:principal-match>`

// RFC 4791 §9.6 binds a CALDAV:calendar-data selection wherever the element
// is spelled, so principal-match projects the generated birthday members as
// calendar-query would: the comp/prop selection and the expansion both apply.
func TestPrincipalMatchProjectsGeneratedBirthdayMembers(t *testing.T) {
	book := store.AddressBook{ID: 5, UserID: 1, Name: "Contacts"}
	h := birthdaySyncServer(book, map[string]*store.Contact{
		"5:ada": birthdayContact("ada", time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC), time.Now()),
	})
	selector := `<C:calendar-data><C:comp name="VCALENDAR"><C:comp name="VEVENT"><C:prop name="UID"/><C:prop name="DTSTART"/></C:comp></C:comp>` +
		`<C:expand start="20300101T000000Z" end="20310101T000000Z"/></C:calendar-data>`
	rr := serveDirectAs(h, &store.User{ID: 1}, "REPORT", birthdayCalendarHref(), "0", fmt.Sprintf(ownerMatchWithProp, selector))
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	ms := decodeMultistatus(t, rr)
	if len(ms.Responses) != 1 {
		t.Fatalf("responses = %v, want the one birthday", ms.hrefs())
	}
	value, err := scalarText(ms.responseForHref(t, ms.hrefs()[0]).assertPropStatus(t, calQN("calendar-data"), http.StatusOK))
	if err != nil {
		t.Fatal(err)
	}
	properties := icalendarPropertiesIn(t, value, "VCALENDAR", "VEVENT")
	if got, want := properties["DTSTART"], []string{"20300515"}; !reflect.DeepEqual(got, want) {
		t.Errorf("expanded DTSTARTs = %v, want %v; value:\n%s", got, want, value)
	}
	if got := properties["SUMMARY"]; len(got) != 0 {
		t.Errorf("an unselected property survived the projection: %v; value:\n%s", got, value)
	}
	if strings.Contains(strings.ToUpper(value), "RRULE") {
		t.Errorf("expanded output still carries a recurrence property; value:\n%s", value)
	}
}

// principal-match negotiates the member data format as the calendaring and
// address book reports do: an unsupported calendar-data media type is refused
// with CALDAV:supported-calendar-data (RFC 4791 §9.6, §1.3: 403) and an
// unsupported address-data one with CARDDAV:supported-address-data (RFC 6352
// §8.6: 415), before any member is read.
func TestPrincipalMatchRefusesUnsupportedDataFormats(t *testing.T) {
	tests := []struct {
		name, target, data string
		status             int
		condition          xml.Name
	}{
		{"calendar-data content-type", "/dav/calendars/5/", `<C:calendar-data content-type="application/json"/>`, http.StatusForbidden, calQN("supported-calendar-data")},
		{"calendar-data version", "/dav/calendars/5/", `<C:calendar-data version="3.0"/>`, http.StatusForbidden, calQN("supported-calendar-data")},
		{"address-data content-type", "/dav/addressbooks/6/", `<CR:address-data content-type="application/json"/>`, http.StatusUnsupportedMediaType, qn(nsCardDAV, "supported-address-data")},
		{"address-data version", "/dav/addressbooks/6/", `<CR:address-data version="2.1"/>`, http.StatusUnsupportedMediaType, qn(nsCardDAV, "supported-address-data")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, owner, events, contacts := memberDataServer()
			rr := serveDirectAs(h, owner, "REPORT", tc.target, "0", fmt.Sprintf(ownerMatchWithProp, tc.data))
			assertErrorConditions(t, rr, tc.status, tc.condition)
			if events.metadataLookupCount != 0 || events.batchResourceLookupCount != 0 || len(events.bodyBatchBytes) != 0 || events.bodyPageLookupCount != 0 {
				t.Fatalf("events read before the data format was refused: %d metadata pages, %d body batches, %d pages with bodies",
					events.metadataLookupCount, len(events.bodyBatchBytes), events.bodyPageLookupCount)
			}
			if contacts.metadataLookupCount != 0 || contacts.batchResourceLookupCount != 0 || len(contacts.bodyBatchBytes) != 0 || contacts.pageLookupCount != 0 {
				t.Fatalf("contacts read before the data format was refused: %d metadata reads, %d body batches, %d pages",
					contacts.metadataLookupCount, len(contacts.bodyBatchBytes), contacts.pageLookupCount)
			}
		})
	}
}

// A legacy row stored with an empty resource name answers under its UID, so
// it can share its href with a row whose resource name is that UID. Each is
// still its own member, and principal-match answers each with its own body.
func TestPrincipalMatchAnswersRowsSharingAnHrefWithTheirOwnBodies(t *testing.T) {
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Work"}
	legacy := buildCalendarObject(buildVEvent("x"))
	named := buildCalendarObject(buildVEvent("y"))
	events := &fakeEventRepo{events: map[string]*store.Event{
		"5:x": {ID: 1, CalendarID: 5, UID: "x", ResourceName: "", RawICAL: legacy, ETag: "legacy"},
		"5:y": {ID: 2, CalendarID: 5, UID: "y", ResourceName: "x", RawICAL: named, ETag: "named"},
	}}
	h := NewDavServer(Options{Store: &store.Store{
		Users:      &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Owner"}}},
		Calendars:  &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: &calendar}},
		Events:     events,
		ACLEntries: &fakeACLRepo{},
	}})
	rr := serveDirectAs(h, &store.User{ID: 1, FullName: "Owner"}, "REPORT", "/dav/calendars/5/", "0", fmt.Sprintf(ownerMatchWithProp, "<C:calendar-data/>"))
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	got := map[string]string{}
	for _, resp := range decodeMultistatus(t, rr).Responses {
		etag, _, _ := resp.findProp(t, davQN("getetag"))
		data, _, _ := resp.findProp(t, calQN("calendar-data"))
		got[strings.Trim(etag.Text, `"`)] = strings.TrimSpace(strings.ReplaceAll(data.Text, "\r\n", "\n"))
	}
	want := map[string]string{
		"legacy": strings.TrimSpace(strings.ReplaceAll(legacy, "\r\n", "\n")),
		"named":  strings.TrimSpace(strings.ReplaceAll(named, "\r\n", "\n")),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("calendar-data by etag = %q, want each row's own body %q", got, want)
	}
}

// DAV:owner of a member is the owner of the collection its href names, which
// a percent-encoded collection name must still resolve: a reader of a
// calendar shared with them under an escaped name owns none of its members.
func TestPrincipalMatchOwnerResolvesEscapedCollectionNames(t *testing.T) {
	calendar := store.Calendar{ID: 5, UserID: 1, Name: "Team Work"}
	events := &fakeEventRepo{events: map[string]*store.Event{
		"5:standup": {ID: 1, CalendarID: 5, UID: "standup", ResourceName: "standup", RawICAL: buildCalendarObject(buildVEvent("standup")), ETag: "standup"},
	}}
	shared := store.CalendarAccess{Calendar: calendar, Shared: true, Privileges: store.CalendarPrivileges{Read: true}, PrivilegesResolved: true}
	reader := &store.User{ID: 2, FullName: "Reader"}
	h := NewDavServer(Options{Store: &store.Store{
		Users: &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1, FullName: "Owner"}, 2: *reader}},
		Calendars: &fakeCalendarRepo{
			calendars:        map[int64]*store.Calendar{5: &calendar},
			accessibleByUser: map[int64][]store.CalendarAccess{2: {shared}},
		},
		Events:     events,
		ACLEntries: &fakeACLRepo{},
	}})
	const ownerMatch = `<D:principal-match xmlns:D="DAV:"><D:principal-property><D:owner/></D:principal-property></D:principal-match>`
	rr := serveDirectAs(h, reader, "REPORT", "/dav/calendars/Team%20Work/", "0", ownerMatch)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	decodeMultistatus(t, rr).assertHrefs(t)
}

// RFC 4791 §9.6.5 expansion can make a match a thousand times its stored
// size. principal-match projects each match against what the multistatus
// byte budget has left, as calendar-query does, and stops at the first whose
// expansion cannot fit: here each of 160 small events expands to about
// 250 KB, so projecting the body batch the matches were read in before
// charging any of it would build some 40 MB to answer a 64 KB ceiling.
func TestPrincipalMatchStopsProjectingAtTheFirstMatchPastTheBudget(t *testing.T) {
	h, _ := largeEventServer(t, byteBudgetConfig(64*1024), 160, 100, "RRULE:FREQ=DAILY;COUNT=1000")
	body := fmt.Sprintf(ownerMatchWithProp, `<C:calendar-data><C:expand start="20240101T000000Z" end="20270101T000000Z"/></C:calendar-data>`)

	var rr *httptest.ResponseRecorder
	allocated := allocatedDuring(func() { rr = serveDirectAs(h, &store.User{ID: 1}, "REPORT", "/dav/calendars/1/", "0", body) })

	assertBareInsufficientStorage(t, rr)
	if allocated > 16<<20 {
		t.Fatalf("the report allocated %d MB answering a 64 KB ceiling: it projected matches past the first that did not fit", allocated>>20)
	}
}

// A match whose expansion the report's recurrence work cannot afford is
// answered with a 500 of its own, as calendar-query answers it, and every
// other match is still answered: the members are matched on their metadata,
// which nothing projects, so the work the first page's matches spent does not
// make the matches on the next page disappear.
func TestPrincipalMatchAnswersEveryMatchOnceTheProjectionWorkRunsOut(t *testing.T) {
	skipUnderRace(t, "spends a whole report's pool on one goroutine")
	useTimezoneOnsets(t, ical.MaxHeldOnsets)
	const hostile, ordinary = 30, multistatusPageSize
	events := hostileResources(hostile, "FREQ=WEEKLY;COUNT=4")
	var want, ordinaryHrefs []string
	for _, event := range events {
		want = append(want, "/dav/calendars/1/"+event.ResourceName+".ics")
	}
	for i := range ordinary {
		uid := fmt.Sprintf("ordinary-%03d", i)
		events["1:"+uid] = &store.Event{ID: int64(hostile + i + 1), CalendarID: 1, UID: uid, ResourceName: uid, ETag: "e",
			RawICAL: buildCalendarObject(buildVEvent(uid, "DTSTART:20240105T090000Z", "DTEND:20240105T100000Z", "RRULE:FREQ=WEEKLY;COUNT=4"))}
		ordinaryHrefs = append(ordinaryHrefs, "/dav/calendars/1/"+uid+".ics")
	}
	want = append(want, ordinaryHrefs...)
	h := hostileRecurrenceServer()
	h.store.Events = &fakeEventRepo{ignoreFilter: true, events: events}
	body := fmt.Sprintf(ownerMatchWithProp, `<C:calendar-data><C:expand start="20240101T000000Z" end="20240201T000000Z"/></C:calendar-data>`)

	rr := serveDirectAs(h, &store.User{ID: 1}, "REPORT", "/dav/calendars/1/", "0", body)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("REPORT = %d, want 207: %.300s", rr.Code, rr.Body.String())
	}
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, want...)
	for _, href := range ordinaryHrefs {
		if status := ms.responseForHref(t, href).Status; !strings.Contains(status, "500") {
			t.Fatalf("%s answered %q, want the 500 of a projection the spent work refused", href, status)
		}
	}
}

// A principal-match the client abandons, or that runs past its deadline,
// while the matches' data is read is answered as every other REPORT answers
// one (answerInterruptedReport): 499 for a client that left, and
// DAV:number-of-matches-within-limits for the deadline, not the 500 of a
// server failure.
func TestPrincipalMatchAnswersAnInterruptedReportAsEveryReportDoes(t *testing.T) {
	cancelled := func() (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx, cancel
	}
	expired := func() (context.Context, context.CancelFunc) {
		return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	}
	for target, data := range map[string]string{
		"/dav/calendars/5/":    `<C:calendar-data/>`,
		"/dav/addressbooks/6/": `<CR:address-data version="4.0"/>`,
	} {
		t.Run(target+" client left", func(t *testing.T) {
			h, owner, _, _ := memberDataServer()
			ctx, cancel := cancelled()
			defer cancel()
			req := newDAVRequest("REPORT", target, strings.NewReader(fmt.Sprintf(ownerMatchWithProp, data)), map[string]string{"Depth": "0"})
			rr := serve(h, owner, req.WithContext(ctx))
			if rr.Code != statusClientClosedRequest || rr.Body.Len() != 0 {
				t.Fatalf("REPORT = %d %q, want %d with no body", rr.Code, rr.Body.String(), statusClientClosedRequest)
			}
		})
		t.Run(target+" deadline", func(t *testing.T) {
			h, owner, _, _ := memberDataServer()
			ctx, cancel := expired()
			defer cancel()
			req := newDAVRequest("REPORT", target, strings.NewReader(fmt.Sprintf(ownerMatchWithProp, data)), map[string]string{"Depth": "0"})
			assertErrorConditions(t, serve(h, owner, req.WithContext(ctx)), http.StatusForbidden, davQN("number-of-matches-within-limits"))
		})
	}
}

// A lock-null member has a name and a lock but no stored entity, so it has
// no data to send: principal-match answers its CARDDAV:address-data or
// CALDAV:calendar-data with a property-level 404 beside the properties it
// has, rather than refusing the whole member with the 406 of a card it
// cannot convert (RFC 6352 §8.7) or answering empty data.
func TestPrincipalMatchAnswersLockNullMembersWithoutData(t *testing.T) {
	tests := []struct {
		name, collection, extension, data string
		property                          xml.Name
	}{
		{"address-data", "/dav/addressbooks/6/", ".vcf", `<CR:address-data version="4.0"/>`, qn(nsCardDAV, "address-data")},
		{"calendar-data", "/dav/calendars/5/", ".ics", `<C:calendar-data/>`, calQN("calendar-data")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, owner, _, _ := memberDataServer()
			h.store.Locks = &fakeLockRepo{}
			draft := tc.collection + "draft" + tc.extension
			if rr := serveDirectAs(h, owner, "LOCK", draft, "0", exclusiveWriteLockBody); rr.Code != http.StatusCreated {
				t.Fatalf("LOCK = %d, want 201: %s", rr.Code, rr.Body.String())
			}
			rr := serveDirectAs(h, owner, "REPORT", tc.collection, "0", fmt.Sprintf(ownerMatchWithProp, "<D:resourcetype/>"+tc.data))
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("REPORT = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			ms := decodeMultistatus(t, rr)
			first := tc.collection + "first" + tc.extension
			ms.assertHrefs(t, first, tc.collection+"second"+tc.extension, draft)
			lockNull := ms.responseForHref(t, draft)
			lockNull.assertPropStatus(t, davQN("resourcetype"), http.StatusOK)
			lockNull.assertPropStatus(t, tc.property, http.StatusNotFound)
			if data := ms.responseForHref(t, first).assertPropStatus(t, tc.property, http.StatusOK); strings.TrimSpace(data.Text) == "" {
				t.Fatalf("%s of a stored member is empty", tc.name)
			}
		})
	}
}
