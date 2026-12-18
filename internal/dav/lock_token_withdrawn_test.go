package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

const sharedWriteLockBody = `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`

const grantReadACLBody = `<?xml version="1.0" encoding="utf-8"?><D:acl xmlns:D="DAV:"><D:ace><D:principal><D:href>/dav/principals/2</D:href></D:principal><D:grant><D:privilege><D:read/></D:privilege></D:grant></D:ace></D:acl>`

// withdrawnLockServer serves, for user 1, calendars 5 and 7, calendar 5
// holding the object "event", and address book 6 holding the card "event",
// with every backend a write method needs to commit without PostgreSQL.
func withdrawnLockServer() (*DavServer, *fakeLockRepo) {
	locks := &fakeLockRepo{locks: map[string]*store.Lock{}}
	calendars := &fakeCalendarRepo{calendars: map[int64]*store.Calendar{
		5: {ID: 5, UserID: 1, Name: "Owner"},
		7: {ID: 7, UserID: 1, Name: "Other"},
	}}
	events := &fakeEventRepo{events: map[string]*store.Event{
		"5:event": {CalendarID: 5, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "event-etag"},
	}}
	dead := &fakeDeadPropertyRepo{}
	return NewDavServer(Options{Store: &store.Store{
		Calendars:     calendars,
		CalendarState: &fakeCalendarStateCreator{calendars: calendars, dead: dead, locks: locks},
		Events:        events,
		AddressBooks:  &fakeAddressBookRepo{books: map[int64]*store.AddressBook{6: {ID: 6, UserID: 1, Name: "Owner"}}},
		Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{
			"6:event": {AddressBookID: 6, UID: "event", ResourceName: "event", RawVCard: buildVCard("3.0", "UID:event", "FN:Event"), ETag: "event-etag"},
		}},
		CalendarTransfers:   events,
		CalendarCollections: &recordingCalendarCollectionBackend{result: &store.CalendarCollectionTransferResult{}},
		Locks:               locks,
		ACLEntries:          &fakeACLRepo{},
		DeadProperties:      dead,
	}}), locks
}

// withdrawnLockRequest sends method to requestURI as user 1 with the given
// headers and body.
func withdrawnLockRequest(h *DavServer, method, requestURI, body string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, requestURI, strings.NewReader(body))
	for key, value := range header {
		req.Header.Set(key, value)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1})))
	return rr
}

// lockFor has user 1 LOCK requestURI with body at depth, and returns the
// new lock's token.
func lockFor(t *testing.T, h *DavServer, requestURI, depth, body string) string {
	t.Helper()
	rr := withdrawnLockRequest(h, "LOCK", requestURI, body, map[string]string{"Depth": depth})
	if rr.Code != http.StatusOK && rr.Code != http.StatusCreated {
		t.Fatalf("LOCK %s = %d: %s", requestURI, rr.Code, rr.Body.String())
	}
	return strings.Trim(rr.Header().Get("Lock-Token"), "<>")
}

func hasLockAt(locks *fakeLockRepo, resourcePath string) bool {
	for _, lock := range locks.locks {
		if lock.ResourcePath == resourcePath {
			return true
		}
	}
	return false
}

// withdrawnLockMethod is one write method whose If header can hold through
// the requester's lock: the lock the untagged lists name, the request, and
// whether it changed anything.
type withdrawnLockMethod struct {
	name string
	// lockURI is locked, with lockDepth and lockBody, for the untagged lists.
	lockURI, lockDepth, lockBody string
	// taggedURI is the resource a tagged list names instead; it is locked
	// in place of lockURI.
	taggedURI string
	// prepare makes any other state the request needs, such as a lock to
	// remove, and returns what send and changed are told about it.
	prepare func(t *testing.T, h *DavServer) string
	// atStoreCheck, when set, installs withdraw where the method's backend
	// checks the locks itself rather than reading them from the lock
	// repository.
	atStoreCheck func(h *DavServer, withdraw func())
	// ifHeader, when set, replaces the scenario's If header: the request
	// relies on other locks besides the one withdrawn.
	ifHeader func(scenario, prepared, lockURI, token string) string
	send     func(h *DavServer, prepared, ifHeader string) *httptest.ResponseRecorder
	changed  func(h *DavServer, locks *fakeLockRepo, prepared string) bool
}

func withdrawnLockMethods() []withdrawnLockMethod {
	const other = "/dav/calendars/5/other.ics"
	send := func(method, requestURI, body string, header map[string]string) func(*DavServer, string, string) *httptest.ResponseRecorder {
		return func(h *DavServer, _ string, ifHeader string) *httptest.ResponseRecorder {
			fields := map[string]string{"If": ifHeader}
			for key, value := range header {
				fields[key] = value
			}
			return withdrawnLockRequest(h, method, requestURI, body, fields)
		}
	}
	event := func(h *DavServer) *store.Event { return h.store.Events.(*fakeEventRepo).events["5:event"] }
	card := func(h *DavServer) *store.Contact { return h.store.Contacts.(*fakeContactRepo).contacts["6:event"] }
	return []withdrawnLockMethod{
		{
			name:    "PROPPATCH",
			lockURI: "/dav/calendars/5/event.ics", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			send: send("PROPPATCH", "/dav/calendars/5/event.ics", conditionalNoteProppatch, nil),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return noteStored(h.store.DeadProperties.(*fakeDeadPropertyRepo), "/dav/calendars/5/event")
			},
		},
		{
			name:    "PUT",
			lockURI: "/dav/calendars/5/event.ics", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			send: send(http.MethodPut, "/dav/calendars/5/event.ics", buildCalendarObject(buildVEvent("event")), map[string]string{"Content-Type": "text/calendar"}),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return event(h).ETag != "event-etag"
			},
		},
		{
			name:    "DELETE member",
			lockURI: "/dav/addressbooks/6/event.vcf", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			send: send(http.MethodDelete, "/dav/addressbooks/6/event.vcf", "", nil),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return card(h) == nil
			},
		},
		{
			name:    "DELETE collection",
			lockURI: "/dav/calendars/5/", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: "/dav/addressbooks/6/other.vcf",
			send: send(http.MethodDelete, "/dav/calendars/5/", "", nil),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return len(h.store.CalendarCollections.(*recordingCalendarCollectionBackend).transfers) != 0
			},
		},
		{
			name:    "MKCOL",
			lockURI: "/dav/addressbooks/NewBook", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			send: send("MKCOL", "/dav/addressbooks/NewBook", "", nil),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return len(h.store.AddressBooks.(*fakeAddressBookRepo).books) != 1
			},
		},
		{
			name:    "MKCALENDAR",
			lockURI: "/dav/calendars/NewCal", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			atStoreCheck: func(h *DavServer, withdraw func()) {
				h.store.CalendarState.(*fakeCalendarStateCreator).beforeCreate = withdraw
			},
			send: send("MKCALENDAR", "/dav/calendars/NewCal", "", nil),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return len(h.store.Calendars.(*fakeCalendarRepo).calendars) != 2
			},
		},
		{
			name:    "COPY",
			lockURI: "/dav/calendars/5/event.ics", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			send: send("COPY", "/dav/calendars/5/event.ics", "", map[string]string{"Destination": "/dav/calendars/7/copied.ics"}),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				_, copied := h.store.Events.(*fakeEventRepo).events["7:event"]
				return copied
			},
		},
		{
			name:    "MOVE",
			lockURI: "/dav/addressbooks/6/event.vcf", lockDepth: "0", lockBody: exclusiveWriteLockBody,
			// A list tagged with the Destination holds through the lock on it.
			taggedURI: "/dav/addressbooks/6/moved.vcf",
			send:      send("MOVE", "/dav/addressbooks/6/event.vcf", "", map[string]string{"Destination": "/dav/addressbooks/6/moved.vcf"}),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				moved := card(h)
				return moved == nil || moved.ResourceName != "event"
			},
		},
		{
			name:    "ACL",
			lockURI: "/dav/calendars/5/", lockDepth: "0", lockBody: exclusiveWriteLockBody, taggedURI: other,
			send: send("ACL", "/dav/calendars/5/", grantReadACLBody, nil),
			changed: func(h *DavServer, _ *fakeLockRepo, _ string) bool {
				return len(h.store.ACLEntries.(*fakeACLRepo).entries) != 0
			},
		},
		{
			name:    "LOCK",
			lockURI: "/dav/calendars/5/", lockDepth: depthInfinity, lockBody: sharedWriteLockBody, taggedURI: other,
			send: send("LOCK", "/dav/calendars/5/event.ics", sharedWriteLockBody, map[string]string{"Depth": "0"}),
			changed: func(_ *DavServer, locks *fakeLockRepo, _ string) bool {
				return hasLockAt(locks, "/dav/calendars/5/event")
			},
		},
		{
			name:    "UNLOCK",
			lockURI: "/dav/calendars/5/event.ics", lockDepth: "0", lockBody: sharedWriteLockBody, taggedURI: other,
			prepare: func(t *testing.T, h *DavServer) string {
				return lockFor(t, h, "/dav/calendars/5/event.ics", "0", sharedWriteLockBody)
			},
			send: func(h *DavServer, unlocked, ifHeader string) *httptest.ResponseRecorder {
				return withdrawnLockRequest(h, "UNLOCK", "/dav/calendars/5/event.ics", "", map[string]string{"If": ifHeader, "Lock-Token": "<" + unlocked + ">"})
			},
			changed: func(_ *DavServer, locks *fakeLockRepo, unlocked string) bool {
				_, held := locks.locks[unlocked]
				return !held
			},
		},
		{
			// The refreshed lock is the If header's first token, and another
			// of the requester's locks on the Request-URI, or on the tagged
			// resource, is the one the holding list also relies on.
			name:    "LOCK refresh",
			lockURI: "/dav/calendars/5/event.ics", lockDepth: "0", lockBody: sharedWriteLockBody, taggedURI: other,
			prepare: func(t *testing.T, h *DavServer) string {
				refreshed := lockFor(t, h, "/dav/calendars/5/event.ics", "0", sharedWriteLockBody)
				h.store.Locks.(*fakeLockRepo).locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
				return refreshed
			},
			ifHeader: func(scenario, refreshed, lockURI, token string) string {
				switch scenario {
				case "another list still holds":
					return "(<" + refreshed + "> <" + token + ">) (<" + refreshed + ">)"
				case "tagged list":
					// RFC 4918 §10.4.2 does not mix tagged lists with untagged ones.
					return "</dav/calendars/5/event.ics> (<" + refreshed + "> <opaquelocktoken:never>) <" + lockURI + "> (<" + token + ">)"
				default:
					return "(<" + refreshed + "> <" + token + ">)"
				}
			},
			send: send("LOCK", "/dav/calendars/5/event.ics", "", nil),
			changed: func(_ *DavServer, locks *fakeLockRepo, refreshed string) bool {
				lock, ok := locks.locks[refreshed]
				return ok && lock.ExpiresAt.After(time.Now().Add(30*time.Minute))
			},
		},
	}
}

// RFC 4918 §10.4: a write proceeds only while its If header holds, and a list
// that holds through a lock token holds only while that lock does. Every
// write method therefore has the store require, when it commits, the lock
// tokens of the list its preconditions held through, whether that list is
// about the Request-URI or tagged with another resource, the Destination of a
// MOVE included; a LOCK refresh, which changes the refreshed lock's expiry,
// is such a write too. A lock withdrawn after the method evaluated its If header,
// at the store's own check of the locks, fails that check; the method then
// evaluates the header again against the locks as they stand, rather than
// committing or spending its retries on the same answer. With no list left
// holding it answers 412 and changes nothing; with another list holding, it
// commits under that one.
func TestWriteMethodsReevaluateALockTokenWithdrawnBeforeTheCommit(t *testing.T) {
	for _, method := range withdrawnLockMethods() {
		for _, scenario := range []struct {
			name     string
			tagged   bool
			ifHeader func(lockURI, token string) string
			succeeds bool
		}{
			{name: "only list", ifHeader: func(_, token string) string { return "(<" + token + ">)" }},
			{name: "another list still holds", succeeds: true,
				ifHeader: func(_, token string) string { return "(<" + token + ">) (Not <opaquelocktoken:never>)" }},
			{name: "tagged list", tagged: true,
				ifHeader: func(lockURI, token string) string { return "<" + lockURI + "> (<" + token + ">)" }},
		} {
			t.Run(method.name+"/"+scenario.name, func(t *testing.T) {
				// serve sends the request, with the If header's lock withdrawn
				// at the store's check when contested, and reports what it
				// answered, whether it changed anything, how many lock reads
				// it made and how many of them came before the withdrawal.
				// Without a backend hook the store's check is the lock read
				// numbered storeCheck.
				serve := func(contested bool, storeCheck int) (*httptest.ResponseRecorder, bool, int, int) {
					h, locks := withdrawnLockServer()
					var prepared string
					if method.prepare != nil {
						prepared = method.prepare(t, h)
					}
					lockURI, depth, body := method.lockURI, method.lockDepth, method.lockBody
					if scenario.tagged {
						lockURI, depth, body = method.taggedURI, "0", exclusiveWriteLockBody
					}
					token := lockFor(t, h, lockURI, depth, body)
					locks.listByResourcesCalls = 0
					withdrawnAfter := storeCheck
					switch {
					case method.atStoreCheck == nil && contested:
						h.store.Locks = &unlockingLockRepo{fakeLockRepo: locks, token: token, unlockAt: storeCheck}
					case contested:
						withdrawnAfter = -1
						method.atStoreCheck(h, func() {
							if withdrawnAfter < 0 {
								delete(locks.locks, token)
								withdrawnAfter = locks.listByResourcesCalls
							}
						})
					}
					ifHeader := scenario.ifHeader(lockURI, token)
					if method.ifHeader != nil {
						ifHeader = method.ifHeader(scenario.name, prepared, lockURI, token)
					}
					rr := method.send(h, prepared, ifHeader)
					return rr, method.changed(h, locks, prepared), locks.listByResourcesCalls, withdrawnAfter
				}

				// The store's own check of the locks is the last lock read a
				// request that commits makes; counting the reads of one finds it.
				rr, changed, storeCheck, _ := serve(false, 0)
				if rr.Code >= http.StatusMultipleChoices || !changed {
					t.Fatalf("uncontended %s = %d, changed = %v; want it to succeed: %s", method.name, rr.Code, changed, rr.Body.String())
				}
				rr, changed, reads, withdrawnAfter := serve(true, storeCheck)
				if scenario.succeeds {
					if rr.Code >= http.StatusMultipleChoices || !changed {
						t.Fatalf("status = %d, changed = %v; want the request to succeed under the list that still holds: %s", rr.Code, changed, rr.Body.String())
					}
				} else if rr.Code != http.StatusPreconditionFailed || changed {
					t.Fatalf("status = %d, changed = %v; want 412 and nothing changed: %s", rr.Code, changed, rr.Body.String())
				}
				if withdrawnAfter < 0 || reads <= withdrawnAfter {
					t.Fatalf("%d lock reads, want the If header evaluated again after the store's check (after read %d)", reads, withdrawnAfter)
				}
			})
		}
	}
}

// The lock a tagged list names is only relied on, not written: a list tagged
// with a resource the requester may read holds through another principal's
// lock on it, which write admission, admitting only the requester's own
// tokens, would refuse with 423. Relying on it refuses nothing, and the write
// commits.
func TestWriteRelyingOnATaggedLockIgnoresOtherLocksOnItsResource(t *testing.T) {
	h, locks := withdrawnLockServer()
	const foreign = "opaquelocktoken:foreign"
	locks.locks[foreign] = &store.Lock{
		Token: foreign, ResourcePath: "/dav/calendars/5/other", UserID: 2,
		LockScope: "exclusive", LockType: "write", Depth: "0", ExpiresAt: time.Now().Add(time.Hour),
	}
	reads := &tokenRecordingLockRepo{fakeLockRepo: locks, seen: map[string]bool{}}
	h.store.Locks = reads
	rr := withdrawnLockRequest(h, "PROPPATCH", "/dav/calendars/5/event.ics", conditionalNoteProppatch, map[string]string{"If": "</dav/calendars/5/other.ics> (<" + foreign + ">)"})
	if rr.Code != http.StatusMultiStatus || !noteStored(h.store.DeadProperties.(*fakeDeadPropertyRepo), "/dav/calendars/5/event") {
		t.Fatalf("status = %d; want 207 storing X:note: %s", rr.Code, rr.Body.String())
	}
	if !reads.seen[foreign] {
		t.Fatal("the request never read the foreign lock on the tagged resource")
	}
}

// tokenRecordingLockRepo records the token of every lock a batched lock read
// returns.
type tokenRecordingLockRepo struct {
	*fakeLockRepo
	seen map[string]bool
}

func (r *tokenRecordingLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	found, err := r.fakeLockRepo.ListByResources(ctx, paths)
	for _, lock := range found {
		r.seen[lock.Token] = true
	}
	return found, err
}
