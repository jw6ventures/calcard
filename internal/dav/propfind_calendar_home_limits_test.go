package dav

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// calendarHomeLimitServer serves the delegate (user 2) one calendar of user 1
// per entry of readable, from 101 on, each shared with it by an entry on the
// collection granting read where readable holds and denying it otherwise,
// under a limit of maxResponses (the default for 0). contacts back its
// birthday calendar.
type calendarHomeLimitServer struct {
	h         *DavServer
	reads     *aclPathReadCounter
	acls      *aclPathCountingRepo
	calendars *calendarAccessCountingRepo
}

func newCalendarHomeLimitServer(maxResponses int, readable []bool, contacts map[string]*store.Contact) *calendarHomeLimitServer {
	calendars := map[int64]*store.Calendar{}
	var accessible []store.CalendarAccess
	var entries []store.ACLEntry
	for i, read := range readable {
		id := int64(101 + i)
		calendar := store.Calendar{ID: id, UserID: 1, Name: fmt.Sprintf("Shared %d", id)}
		calendars[id] = &calendar
		entries = append(entries, delegateACE(calendarCollectionResourcePath(id), "read", read))
		privileges := store.CalendarPrivileges{}
		if read {
			privileges = store.CalendarPrivileges{Read: true, ReadFreeBusy: true}
		}
		accessible = append(accessible, store.CalendarAccess{Calendar: calendar, Shared: true, Privileges: privileges, PrivilegesResolved: true})
	}
	cfg := &config.Config{}
	cfg.DAV.MaxMultistatusResponses = maxResponses
	cfg.DAV.PropfindInfinityEnabled = true
	reads := newACLPathReadCounter(entries)
	s := &calendarHomeLimitServer{
		reads:     reads,
		acls:      &aclPathCountingRepo{ACLRepository: reads},
		calendars: &calendarAccessCountingRepo{CalendarRepository: &fakeCalendarRepo{calendars: calendars, accessibleByUser: map[int64][]store.CalendarAccess{aclPrefetchSharee: accessible}}},
	}
	s.h = NewDavServer(Options{Config: cfg, Store: &store.Store{
		Calendars:  s.calendars,
		Events:     &fakeEventRepo{events: map[string]*store.Event{}},
		Contacts:   &fakeContactRepo{contacts: contacts},
		ACLEntries: s.acls,
	}})
	return s
}

// propfind answers the delegate's PROPFIND of its calendar home at depth,
// requiring status.
func (s *calendarHomeLimitServer) propfind(t *testing.T, depth string, status int) {
	t.Helper()
	rr := serveDirectAs(s.h, &store.User{ID: aclPrefetchSharee}, "PROPFIND", "/dav/calendars/", depth, propfindOf(`<D:displayname/>`))
	if rr.Code != status {
		t.Fatalf("status = %d, want %d: %s", rr.Code, status, rr.Body.String())
	}
	if s.calendars.getAccessible != 0 {
		t.Errorf("GetAccessible calls = %d, want 0 after ListAccessible", s.calendars.getAccessible)
	}
}

// readPaths lists the ACL paths read, sorted.
func (s *calendarHomeLimitServer) readPaths() []string {
	return slices.Sorted(maps.Keys(s.reads.reads))
}

// sharedCalendarPaths lists the collection paths of calendars first to
// last-1 of calendarHomeLimitServer, sorted as readPaths sorts them.
func sharedCalendarPaths(first, last int) []string {
	var paths []string
	for i := first; i < last; i++ {
		paths = append(paths, calendarCollectionResourcePath(int64(101+i)))
	}
	slices.Sort(paths)
	return paths
}

// A home whose own response and the birthday calendar's already fill the
// answer reads the ACL of none of the calendars shared with the user.
func TestCalendarHomeAtResponseLimitReadsNoSharedACLs(t *testing.T) {
	s := newCalendarHomeLimitServer(1, slices.Repeat([]bool{true}, multistatusPageSize+10), nil)

	s.propfind(t, "1", http.StatusInsufficientStorage)

	if paths := s.readPaths(); len(paths) != 0 {
		t.Errorf("ACL paths read = %v, want none: no shared calendar fits the answer", paths)
	}
}

// A listing the limit cuts short reads the ACLs a batch at a time, each no
// larger than the responses the answer still has room for: the first batch's
// unreadable calendars leave room for a second, and the calendars after it
// are read by neither.
func TestCalendarHomeReadsSharedACLsOnlyForBatchesThatFit(t *testing.T) {
	readable := append([]bool{false, false}, slices.Repeat([]bool{true}, 20)...)
	// home, birthday and four calendars fill the build: one past the limit.
	s := newCalendarHomeLimitServer(5, readable, nil)

	s.propfind(t, "1", http.StatusInsufficientStorage)

	if want, got := sharedCalendarPaths(0, 6), s.readPaths(); !slices.Equal(got, want) {
		t.Errorf("ACL paths read = %v, want %v", got, want)
	}
	if s.acls.queries != 2 {
		t.Errorf("ACL queries = %d, want 2: a batch of four, then of the two left room for", s.acls.queries)
	}
}

// A Depth: infinity listing whose birthday members fill the answer reads the
// ACL of no calendar it lists after them.
func TestCalendarHomeInfinityBirthdayMembersFillingTheAnswerReadNoSharedACLs(t *testing.T) {
	contacts := map[string]*store.Contact{}
	for i := 1; i <= 5; i++ {
		uid, name := fmt.Sprintf("contact-%d", i), fmt.Sprintf("Person %d", i)
		birthday := time.Date(1990, 6, 15, 0, 0, 0, 0, time.UTC)
		contacts["1:"+uid] = &store.Contact{ID: int64(i), AddressBookID: 1, UID: uid, DisplayName: &name, Birthday: &birthday}
	}
	s := newCalendarHomeLimitServer(3, slices.Repeat([]bool{true}, 10), contacts)

	s.propfind(t, depthInfinity, http.StatusInsufficientStorage)

	if paths := s.readPaths(); len(paths) != 0 {
		t.Errorf("ACL paths read = %v, want none: the birthday members fill the answer", paths)
	}
}

// A listing every calendar of which fits one batch reads their ACLs in one
// query, however many there are.
func TestCalendarHomeListingWithinOneBatchReadsSharedACLsInOneQuery(t *testing.T) {
	for _, shared := range []int{2, multistatusPageSize} {
		s := newCalendarHomeLimitServer(0, slices.Repeat([]bool{true}, shared), nil)

		s.propfind(t, "1", http.StatusMultiStatus)

		if s.acls.queries != 1 || s.acls.paths != shared {
			t.Errorf("%d shared: ACL queries = %d naming %d paths, want 1 naming every shared calendar", shared, s.acls.queries, s.acls.paths)
		}
	}
}

// A run of calendars the user may not read answers nothing, so the batches
// grow while it lasts rather than staying at the one or two responses the
// answer has room for: the listing reaches the readable calendar after a
// hundred unreadable ones in a handful of ACL queries, not one per calendar.
func TestCalendarHomeUnreadableRunGrowsTheACLBatches(t *testing.T) {
	readable := append(slices.Repeat([]bool{false}, 100), true)
	// home, birthday and the one readable calendar fill the answer exactly.
	s := newCalendarHomeLimitServer(3, readable, nil)

	rr := serveDirectAs(s.h, &store.User{ID: aclPrefetchSharee}, "PROPFIND", "/dav/calendars/", "1", propfindOf(`<D:displayname/>`))

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("status = %d, want %d: %s", rr.Code, http.StatusMultiStatus, rr.Body.String())
	}
	lastHref := ensureCollectionHref(calendarCollectionResourcePath(int64(101 + len(readable) - 1)))
	if !strings.Contains(rr.Body.String(), lastHref) {
		t.Errorf("answer does not list the readable calendar %s: %s", lastHref, rr.Body.String())
	}
	if want, got := sharedCalendarPaths(0, len(readable)), s.readPaths(); !slices.Equal(got, want) {
		t.Errorf("ACL paths read = %v, want every shared calendar's", got)
	}
	if s.acls.queries > 7 {
		t.Errorf("ACL queries = %d, want at most 7: batches of 2, 4, 8, ... reach the 101st calendar", s.acls.queries)
	}
}
