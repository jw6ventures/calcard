package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// legacyTransferMemberNames are the stored names of a calendar holding an
// ordinary member, a legacy slash member that has a path of its own, and
// legacy members that have none (addressableMemberName).
var legacyTransferMemberNames = []string{"plain", "team/alice", "team/../event", "/event"}

func legacyTransferServer(entries []store.ACLEntry) (*DavServer, *recordingCalendarCollectionBackend) {
	source := store.Calendar{ID: 1, UserID: 1, Name: "Source", CTag: 3}
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	for i, name := range legacyTransferMemberNames {
		uid := "legacy-" + string(rune('a'+i))
		events.events["1:"+uid] = &store.Event{ID: int64(10 + i), CalendarID: 1, UID: uid, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: uid}
	}
	backend := &recordingCalendarCollectionBackend{}
	return NewDavServer(Options{Store: &store.Store{
		Calendars:           &fakeCalendarRepo{calendars: map[int64]*store.Calendar{source.ID: &source}},
		Events:              events,
		ACLEntries:          &fakeACLRepo{entries: entries},
		CalendarCollections: backend,
	}}), backend
}

func transferCalendarAs(h *DavServer, user *store.User, method string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/dav/calendars/1/", nil)
	req.Header.Set("Destination", "/dav/calendars/copied")
	req.Header.Set("Depth", "infinity")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// RFC 4918 §9.8.3 and §9.9.2: a Depth: infinity COPY duplicates, and a MOVE
// carries, every member of the collection. A legacy member whose stored name
// has no path of its own is served at no URL, yet it is still the
// collection's: it goes with the collection under its stored name unchanged
// whenever the requester may read the collection, decided by the collection's
// entries alone since no member-level ACL can name it -- not even an entry at
// the sibling path its name cleans to.
func TestCalendarCollectionTransferCarriesUnaddressableMembers(t *testing.T) {
	owner, delegate, stranger := &store.User{ID: 1}, &store.User{ID: 2}, &store.User{ID: 3}
	entries := []store.ACLEntry{
		delegateACE("/dav/calendars/1", "read", true),
		delegateACE("/dav/calendars/1/event", "read", false),
	}
	for _, tc := range []struct {
		user   *store.User
		method string
	}{
		{owner, "COPY"},
		{owner, "MOVE"},
		{delegate, "COPY"},
	} {
		h, backend := legacyTransferServer(entries)
		rr := transferCalendarAs(h, tc.user, tc.method)
		if rr.Code != http.StatusCreated {
			t.Fatalf("%s by user %d = %d, want 201: %s", tc.method, tc.user.ID, rr.Code, rr.Body.String())
		}
		if len(backend.transfers) != 1 {
			t.Fatalf("%s by user %d reached the store %d times, want once", tc.method, tc.user.ID, len(backend.transfers))
		}
		var names []string
		for _, member := range backend.transfers[0].Members {
			names = append(names, member.ResourceName)
		}
		slices.Sort(names)
		want := slices.Sorted(slices.Values(legacyTransferMemberNames))
		if !slices.Equal(names, want) {
			t.Errorf("%s by user %d carried members %q, want %q under their stored names", tc.method, tc.user.ID, names, want)
		}
	}

	// A requester who holds nothing on the collection copies nothing of it.
	h, backend := legacyTransferServer(entries)
	if rr := transferCalendarAs(h, stranger, "COPY"); rr.Code < 400 || rr.Code == http.StatusMultiStatus {
		t.Errorf("COPY by a stranger = %d, want it refused: %s", rr.Code, rr.Body.String())
	}
	if len(backend.transfers) != 0 {
		t.Errorf("COPY by a stranger reached the store: %#v", backend.transfers)
	}
}
