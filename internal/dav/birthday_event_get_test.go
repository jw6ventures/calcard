package dav

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// birthdayCountingContacts is the contact fake read the way the store reads
// the birthday set -- only contacts in books their user owns, ordered by
// display name -- counting the reads a birthday resource costs. The set is
// listed from the fixture once and copied per call, as rows are per query.
type birthdayCountingContacts struct {
	*fakeContactRepo
	books      *fakeAddressBookRepo
	listed     map[int64][]store.Contact
	listings   int
	uidLookups int
	rowsRead   int
}

func (r *birthdayCountingContacts) ListWithBirthdaysByUserLimit(ctx context.Context, userID int64, limit int) ([]store.Contact, error) {
	r.listings++
	rows, ok := r.listed[userID]
	if !ok {
		rows = r.ownedBirthdays(userID)
		r.listed[userID] = rows
	}
	rows = truncateToLimit(slices.Clone(rows), limit)
	r.rowsRead += len(rows)
	return rows, nil
}

func (r *birthdayCountingContacts) ownedBirthdays(userID int64) []store.Contact {
	var rows []store.Contact
	for _, c := range r.contacts {
		book := r.books.books[c.AddressBookID]
		if c.Birthday == nil || book == nil || book.UserID != userID {
			continue
		}
		row := *c
		row.RawVCard = ""
		rows = append(rows, row)
	}
	// ORDER BY display_name puts NULLs last; the ID only makes the fake's
	// order deterministic.
	slices.SortFunc(rows, func(a, b store.Contact) int {
		switch {
		case a.DisplayName == nil && b.DisplayName != nil:
			return 1
		case a.DisplayName != nil && b.DisplayName == nil:
			return -1
		case a.DisplayName != nil && *a.DisplayName != *b.DisplayName:
			return strings.Compare(*a.DisplayName, *b.DisplayName)
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return rows
}

func (r *birthdayCountingContacts) GetBirthdayContact(ctx context.Context, userID, addressBookID int64, uid string) (*store.Contact, error) {
	r.uidLookups++
	if book := r.books.books[addressBookID]; book == nil || book.UserID != userID {
		return nil, nil
	}
	c, err := r.fakeContactRepo.GetBirthdayContact(ctx, userID, addressBookID, uid)
	if c != nil {
		r.rowsRead++
	}
	return c, err
}

func (r *birthdayCountingContacts) resetCounts() {
	r.listings, r.uidLookups, r.rowsRead = 0, 0, 0
}

func birthdayGetServer(cfg *config.Config, books *fakeAddressBookRepo, contacts map[string]*store.Contact) (*DavServer, *birthdayCountingContacts) {
	counting := &birthdayCountingContacts{
		fakeContactRepo: &fakeContactRepo{contacts: contacts},
		books:           books,
		listed:          map[int64][]store.Contact{},
	}
	return &DavServer{cfg: cfg, store: &store.Store{
		Calendars:        &fakeCalendarRepo{},
		Events:           &fakeEventRepo{},
		DeletedResources: &fakeDeletedResourceRepo{},
		AddressBooks:     books,
		Contacts:         counting,
	}}, counting
}

// referenceBirthdayGet answers req as the birthday branch of get did by
// generating the whole collection and scanning it for the requested name, so
// a single-resource read is judged against the full generation it replaces.
func referenceBirthdayGet(t *testing.T, h *DavServer, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	rr := httptest.NewRecorder()
	user, _ := auth.UserFromContext(req.Context())
	calendarID, name, matched, err := h.parseCalendarResourcePath(req.Context(), user, path.Clean(req.URL.Path))
	if err != nil || !matched || calendarID != birthdayCalendarID {
		t.Fatalf("%s does not name a birthday resource: matched=%v err=%v", req.URL.Path, matched, err)
	}
	events, err := h.generateBirthdayEvents(req.Context(), user.ID)
	if errors.Is(err, errTooManyCandidateRows) {
		writeInsufficientStorage(rr)
		return rr
	}
	if err != nil {
		t.Fatalf("generateBirthdayEvents: %v", err)
	}
	var event *store.Event
	for i := range events {
		if events[i].UID == name {
			event = &events[i]
			break
		}
	}
	h.writeCalendarObject(rr, req, event)
	return rr
}

// birthdayGetFixture is the user's two address books, a book of another user
// shared with them and one not shared, and contacts covering every rule the
// generated collection applies to a contact. Beside the names it returns
// those decoding to a UID no PostgreSQL text parameter can carry.
func birthdayGetFixture() (*fakeAddressBookRepo, map[string]*store.Contact, []string, []string) {
	created := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	books := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
			6: {ID: 6, UserID: 1, Name: "Work"},
			7: {ID: 7, UserID: 2, Name: "Shared"},
			8: {ID: 8, UserID: 2, Name: "Private"},
		},
	}
	books.accessibleByUser = map[int64][]store.AddressBook{1: {*books.books[5], *books.books[6], *books.books[7]}}
	contacts := map[string]*store.Contact{}
	var id int64
	add := func(bookID int64, uid string, displayName *string, birthday *time.Time) {
		id++
		contacts[fmt.Sprintf("%d:%s", bookID, uid)] = &store.Contact{
			ID: id, AddressBookID: bookID, UID: uid, ResourceName: uid, RawVCard: "BEGIN:VCARD\r\nEND:VCARD\r\n",
			ETag: fmt.Sprintf("etag-%d", id), DisplayName: displayName, Birthday: birthday, LastModified: created.Add(time.Duration(id) * time.Minute),
		}
	}
	name := func(s string) *string { return &s }
	date := func(year int, month time.Month, day int) *time.Time {
		d := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
		return &d
	}
	add(5, "alice", name("Alice"), date(1990, time.May, 15))
	add(5, "no-year", name("Nora"), date(store.NoYearBirthdayYear, time.February, 29))
	add(5, "blank-fn", name("  \t"), date(1985, time.July, 1))
	add(5, "no-fn", nil, date(1985, time.July, 2))
	add(5, "1-x", name("Dash"), date(1970, time.January, 1))
	add(5, "a-b@c/d%41;e,f\\g", name("Tricky"), date(1999, time.December, 31))
	add(5, "x@calcard", name("Suffix"), date(2001, time.August, 8))
	add(5, "ctl\x01uid", name("Control"), date(2002, time.September, 9))
	add(5, "Ünïcødé", name("Unicode"), date(2003, time.October, 10))
	add(5, strings.Repeat("long-", 400), name("Long"), date(2004, time.November, 11))
	add(5, "removed", name("Removed"), nil)
	add(6, "alice", name("Alice at work"), date(1991, time.June, 16))
	add(7, "shared", name("Shared"), date(1980, time.March, 3))
	add(8, "private", name("Private"), date(1981, time.April, 4))

	var names []string
	for _, c := range contacts {
		names = append(names, birthdayEventUID(c.AddressBookID, c.UID))
	}
	slices.Sort(names)
	names = append(names,
		"birthday-5-nobody@calcard",
		"birthday-999-alice@calcard",
		"birthday-05-alice@calcard",
		"birthday-+5-alice@calcard",
		"birthday--5-alice@calcard",
		"birthday-5-alice",
		"birthday-5-a-b@c%2fd%2541%3Be%2Cf%5Cg@calcard",
		"birthday-5-%ZZ@calcard",
		"birthday-5-ctl\x01uid@calcard",
		"birthday-@calcard",
		"birthday-",
		"alice",
	)
	return books, contacts, names, []string{"birthday-5-%00@calcard", "birthday-5-\xff@calcard"}
}

// A read of one generated birthday resource answers exactly what generating
// the whole collection and picking the resource out of it answered, for every
// name, while it reads only the one contact the name identifies and never
// lists the collection. A name decoding to a UID the store cannot hold reads
// nothing at all.
func TestBirthdayEventGetMatchesFullGeneration(t *testing.T) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	for _, tc := range []struct {
		name string
		cfg  *config.Config
	}{
		{name: "budget off", cfg: unlimited},
		{name: "default budget", cfg: &config.Config{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			books, contacts, names, unstorable := birthdayGetFixture()
			h, counting := birthdayGetServer(tc.cfg, books, contacts)
			user := &store.User{ID: 1}
			found := 0
			for _, name := range append(names, unstorable...) {
				href := calendarObjectHref(birthdayCalendarHref(), name)
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					newRequest := func() *http.Request {
						req := httptest.NewRequest(method, href, nil)
						return req.WithContext(auth.WithUser(req.Context(), user))
					}
					counting.resetCounts()
					books.getByIDCalls = 0
					got := httptest.NewRecorder()
					h.ServeHTTP(got, newRequest())
					listings, uidLookups, bookReads := counting.listings, counting.uidLookups, books.getByIDCalls
					want := referenceBirthdayGet(t, h, newRequest())
					assertSameBirthdayAnswer(t, method+" "+name, got, want)
					if method == http.MethodGet && got.Code == http.StatusOK {
						found++
					}
					if listings != 0 {
						t.Errorf("%s %q listed the birthday set %d times, want 0", method, name, listings)
					}
					if uidLookups > 1 {
						t.Errorf("%s %q read %d contacts, want at most 1", method, name, uidLookups)
					}
					if slices.Contains(unstorable, name) && uidLookups+bookReads != 0 {
						t.Errorf("%s %q read %d contacts and %d books, want none", method, name, uidLookups, bookReads)
					}
				}
				if etag := referenceBirthdayGet(t, h, birthdayGetRequest(href, user, "")).Header().Get("ETag"); etag != "" {
					got := httptest.NewRecorder()
					h.ServeHTTP(got, birthdayGetRequest(href, user, etag))
					assertSameBirthdayAnswer(t, "conditional GET "+name, got, referenceBirthdayGet(t, h, birthdayGetRequest(href, user, etag)))
				}
			}
			// Each birthday in the user's own two books.
			if want := 11; found != want {
				t.Errorf("%d names answered 200, want %d", found, want)
			}
		})
	}
}

// The row budget bounds listing the collection, not reading one member of it,
// as it bounds no member read of a stored collection: once the user's set
// passes the budget, a GET or HEAD of one member still answers what it
// answers for a set within the budget, while PROPFIND Depth:1 and a REPORT
// over the collection are refused as before.
func TestBirthdayMemberReadIsNotRefusedByTheListingBudget(t *testing.T) {
	overBudget := &config.Config{}
	overBudget.DAV.MaxReportCandidateRows = 3
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	books, contacts, _, _ := birthdayGetFixture()
	h, counting := birthdayGetServer(overBudget, books, contacts)
	withinBudget, _ := birthdayGetServer(unlimited, books, contacts)
	user := &store.User{ID: 1}
	for name, wantStatus := range map[string]int{
		birthdayEventUID(5, "alice"):     http.StatusOK,
		birthdayEventUID(6, "alice"):     http.StatusOK,
		birthdayEventUID(5, "no-year"):   http.StatusOK,
		birthdayEventUID(5, "nobody"):    http.StatusNotFound,
		birthdayEventUID(5, "removed"):   http.StatusNotFound,
		birthdayEventUID(8, "private"):   http.StatusNotFound,
		"birthday-05-alice@calcard":      http.StatusNotFound,
		"not-a-birthday-resource-at-all": http.StatusNotFound,
	} {
		href := calendarObjectHref(birthdayCalendarHref(), name)
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			newRequest := func() *http.Request {
				req := httptest.NewRequest(method, href, nil)
				return req.WithContext(auth.WithUser(req.Context(), user))
			}
			counting.resetCounts()
			got := httptest.NewRecorder()
			h.ServeHTTP(got, newRequest())
			if got.Code != wantStatus {
				t.Errorf("%s %q status = %d, want %d", method, name, got.Code, wantStatus)
			}
			assertSameBirthdayAnswer(t, method+" "+name, got, referenceBirthdayGet(t, withinBudget, newRequest()))
			if counting.listings != 0 || counting.uidLookups > 1 {
				t.Errorf("%s %q listed the set %d times and read %d contacts, want 0 and at most 1", method, name, counting.listings, counting.uidLookups)
			}
		}
	}

	member := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, "alice"))
	propfind := `<D:propfind xmlns:D="DAV:"><D:prop><D:getetag/></D:prop></D:propfind>`
	if rr := serveDirectAs(h, user, "PROPFIND", birthdayCalendarHref(), "1", propfind); rr.Code != http.StatusInsufficientStorage {
		t.Errorf("PROPFIND Depth:1 over the budget status = %d, want 507: %s", rr.Code, rr.Body.String())
	}
	multiget := `<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><D:href>` + member + `</D:href></C:calendar-multiget>`
	if rr := serveDirectAs(h, user, "REPORT", birthdayCalendarHref(), "1", multiget); rr.Code != http.StatusInsufficientStorage {
		t.Errorf("calendar-multiget over the budget status = %d, want 507: %s", rr.Code, rr.Body.String())
	}
}

// An If header tagged with a birthday member is judged against that member's
// generated entity tag, read alone as a GET of it is: a matching tag holds, a
// different one or a member that is not there fails, and no list of the
// collection is read to find out.
func TestIfHeaderTaggedWithABirthdayMemberReadsOnlyThatMember(t *testing.T) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	for _, cfg := range []*config.Config{unlimited, {}} {
		books, contacts, _, _ := birthdayGetFixture()
		h, counting := birthdayGetServer(cfg, books, contacts)
		user := &store.User{ID: 1}
		target := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, "alice"))
		tagged := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(6, "alice"))
		missing := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, "nobody"))
		taggedETag := referenceBirthdayGet(t, h, birthdayGetRequest(tagged, user, "")).Header().Get("ETag")
		if taggedETag == "" {
			t.Fatalf("%s has no entity tag", tagged)
		}
		for _, tc := range []struct {
			ifHeader   string
			wantStatus int
		}{
			{ifHeader: "<" + tagged + "> ([" + taggedETag + "])", wantStatus: http.StatusOK},
			{ifHeader: "<" + tagged + "> ([\"another\"])", wantStatus: http.StatusPreconditionFailed},
			{ifHeader: "<" + missing + "> ([\"another\"])", wantStatus: http.StatusPreconditionFailed},
			{ifHeader: "<" + missing + "> (Not [\"another\"])", wantStatus: http.StatusOK},
		} {
			req := birthdayGetRequest(target, user, "")
			req.Header.Set("If", tc.ifHeader)
			counting.resetCounts()
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.wantStatus {
				t.Errorf("GET with If: %s status = %d, want %d: %s", tc.ifHeader, rr.Code, tc.wantStatus, rr.Body.String())
			}
			if counting.listings != 0 {
				t.Errorf("GET with If: %s listed the birthday set %d times, want 0", tc.ifHeader, counting.listings)
			}
			if counting.uidLookups > 2 {
				t.Errorf("GET with If: %s read %d contacts, want at most 2", tc.ifHeader, counting.uidLookups)
			}
		}
	}
}

func birthdayGetRequest(href string, user *store.User, ifNoneMatch string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, href, nil)
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}
	return req.WithContext(auth.WithUser(req.Context(), user))
}

func assertSameBirthdayAnswer(t *testing.T, label string, got, want *httptest.ResponseRecorder) {
	t.Helper()
	if got.Code != want.Code {
		t.Errorf("%s: status = %d, want %d (%s)", label, got.Code, want.Code, got.Body.String())
	}
	for _, header := range []string{"ETag", "Last-Modified", "Content-Type"} {
		if g, w := got.Header().Get(header), want.Header().Get(header); g != w {
			t.Errorf("%s: %s = %q, want %q", label, header, g, w)
		}
	}
	if got.Body.String() != want.Body.String() {
		t.Errorf("%s: body differs\n got: %q\nwant: %q", label, got.Body.String(), want.Body.String())
	}
}

// Every resource name the collection generates reads back as the book and
// contact UID it was generated from, so a name read back can identify no
// contact but the one whose event carries it.
func FuzzBirthdayEventUIDReadsBackItsContact(f *testing.F) {
	f.Add(int64(5), "alice")
	f.Add(int64(5), "1-x")
	f.Add(int64(51), "")
	f.Add(int64(-5), "-")
	f.Add(int64(0), "x@calcard")
	f.Add(int64(math.MaxInt64), "a-b@c/d%41;e,f\\g")
	f.Add(int64(math.MinInt64), "%2F%25/..")
	f.Add(int64(7), "\x00\x01\xff\u00e9")
	f.Fuzz(func(t *testing.T, bookID int64, contactUID string) {
		name := birthdayEventUID(bookID, contactUID)
		gotBook, gotUID, ok := parseBirthdayEventUID(name)
		if !ok || gotBook != bookID || gotUID != contactUID {
			t.Fatalf("parseBirthdayEventUID(%q) = %d, %q, %v; want %d, %q, true", name, gotBook, gotUID, ok, bookID, contactUID)
		}
	})
}
