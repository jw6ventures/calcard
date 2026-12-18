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

const conditionalNoteProppatch = `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop><X:note>n</X:note></D:prop></D:set></D:propertyupdate>`

// proppatchConditionServer is objectWriteServer with a dead property store,
// which the PROPPATCH writes X:note into.
func proppatchConditionServer(locks *fakeLockRepo, entries []store.ACLEntry) (*DavServer, *fakeDeadPropertyRepo) {
	h := objectWriteServer(locks, entries)
	dead := &fakeDeadPropertyRepo{}
	h.store.DeadProperties = dead
	return h, dead
}

// grantsOn grants principal 3 privileges on collection.
func grantsOn(collection string, privileges ...string) []store.ACLEntry {
	entries := make([]store.ACLEntry, 0, len(privileges))
	for _, privilege := range privileges {
		entries = append(entries, store.ACLEntry{ResourcePath: collection, PrincipalHref: "/dav/principals/3/", IsGrant: true, Privilege: privilege})
	}
	return entries
}

func sendConditionalProppatch(h *DavServer, user *store.User, requestURI string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("PROPPATCH", requestURI, strings.NewReader(conditionalNoteProppatch))
	for key, value := range header {
		req.Header.Set(key, value)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	return rr
}

func noteStored(dead *fakeDeadPropertyRepo, resourcePath string) bool {
	_, ok := dead.properties[resourcePath]["urn:x\x00note"]
	return ok
}

// RFC 3744 grants DAV:write-properties apart from DAV:read, and RFC 4918
// §7.5 has a write to a locked resource submit the lock's token in an If
// header. A delegate holding only write-properties and the lock therefore
// changes the locked resource's properties with its token: the condition is
// matched against its own lock, which needs none of the state it may not read.
func TestProppatchByWriteOnlyDelegateHoldingTheLockSucceeds(t *testing.T) {
	const token = "opaquelocktoken:delegate"
	delegate := &store.User{ID: 3}
	for _, d := range objectWriteDomains {
		member := d.collectionPath + "/event" + d.extension
		for _, tc := range []struct {
			name, requestURI, lockPath, depth string
		}{
			{name: "collection", requestURI: d.collectionPath + "/", lockPath: d.collectionPath, depth: "0"},
			{name: "member", requestURI: member, lockPath: d.collectionPath + "/event", depth: "0"},
			{name: "member of a locked collection", requestURI: member, lockPath: d.collectionPath, depth: depthInfinity},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				locks := &fakeLockRepo{locks: map[string]*store.Lock{token: {
					Token: token, ResourcePath: tc.lockPath, UserID: delegate.ID,
					LockScope: "exclusive", LockType: "write", Depth: tc.depth, ExpiresAt: time.Now().Add(time.Hour),
				}}}
				h, dead := proppatchConditionServer(locks, grantsOn(d.collectionPath, "write-properties"))
				rr := sendConditionalProppatch(h, delegate, tc.requestURI, map[string]string{"If": "(<" + token + ">)"})
				resourcePath := strings.TrimSuffix(strings.TrimSuffix(tc.requestURI, d.extension), "/")
				if rr.Code != http.StatusMultiStatus || !noteStored(dead, resourcePath) {
					t.Fatalf("status = %d, stored = %v; want 207 and X:note stored at %s: %s", rr.Code, dead.properties, resourcePath, rr.Body.String())
				}
			})
		}
	}
}

// A delegate that may write a resource's properties but not read it is told
// nothing of its state (RFC 4918 §20.7, RFC 3744 §7.1.1): as for any resource
// the requester may not read (TestRFC4918_PreconditionsDiscloseNothingToANonReader),
// every entity tag or sync token it names fails alike with 412, the current
// one as a stale one, and nothing is written. That the resource exists is no
// secret from it, since an unconditional PROPPATCH of it succeeds, so
// If-Match "*" holds and a missing member is 404 whatever the conditions say.
// A reader's current validators still hold.
func TestProppatchByWriteOnlyDelegateFailsEveryValidator412Alike(t *testing.T) {
	delegate := &store.User{ID: 3}
	for _, d := range objectWriteDomains {
		kind := map[string]string{"calendar": syncKindCalendar, "address book": syncKindAddressBook}[d.name]
		id := map[string]int64{"calendar": 5, "address book": 6}[d.name]
		current := "(<" + buildSyncToken(kind, id, time.Time{}) + ">)"
		stale := "(<" + buildSyncToken(kind, id, time.Unix(1, 0)) + ">)"
		member := d.collectionPath + "/event" + d.extension
		for _, tc := range []struct {
			name, requestURI, resourcePath string
			validator, wrong, header       string
		}{
			{name: "member", requestURI: member, resourcePath: d.collectionPath + "/event", header: "If-Match", validator: `"event-etag"`, wrong: `"wrong"`},
			{name: "collection", requestURI: d.collectionPath + "/", resourcePath: d.collectionPath, header: "If", validator: current, wrong: stale},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				h, dead := proppatchConditionServer(&fakeLockRepo{}, grantsOn(d.collectionPath, "write-properties"))
				held := sendConditionalProppatch(h, delegate, tc.requestURI, map[string]string{tc.header: tc.validator})
				wrong := sendConditionalProppatch(h, delegate, tc.requestURI, map[string]string{tc.header: tc.wrong})
				if held.Code != http.StatusPreconditionFailed || wrong.Code != held.Code || wrong.Body.String() != held.Body.String() {
					t.Fatalf("current validator = %d %q, wrong one = %d %q; want both the same 412", held.Code, held.Body.String(), wrong.Code, wrong.Body.String())
				}
				if noteStored(dead, tc.resourcePath) {
					t.Fatal("a failed PROPPATCH stored X:note")
				}

				reader, readerDead := proppatchConditionServer(&fakeLockRepo{}, grantsOn(d.collectionPath, "read", "write-properties"))
				if rr := sendConditionalProppatch(reader, delegate, tc.requestURI, map[string]string{tc.header: tc.validator}); rr.Code != http.StatusMultiStatus || !noteStored(readerDead, tc.resourcePath) {
					t.Fatalf("reader's current validator = %d, want 207 storing X:note: %s", rr.Code, rr.Body.String())
				}
			})
		}
		t.Run(d.name+"/If-Match star", func(t *testing.T) {
			h, dead := proppatchConditionServer(&fakeLockRepo{}, grantsOn(d.collectionPath, "write-properties"))
			if rr := sendConditionalProppatch(h, delegate, member, map[string]string{"If-Match": "*"}); rr.Code != http.StatusMultiStatus || !noteStored(dead, d.collectionPath+"/event") {
				t.Fatalf("If-Match * = %d, want 207 storing X:note: %s", rr.Code, rr.Body.String())
			}
		})
		t.Run(d.name+"/missing member", func(t *testing.T) {
			h, _ := proppatchConditionServer(&fakeLockRepo{}, grantsOn(d.collectionPath, "write-properties"))
			if rr := sendConditionalProppatch(h, delegate, d.collectionPath+"/missing"+d.extension, map[string]string{"If-Match": `"event-etag"`}); rr.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want 404: %s", rr.Code, rr.Body.String())
			}
		})
	}
}

// RFC 9110 §13.2.1 evaluates the preconditions before the request content is
// processed, so a PROPPATCH checks them before its body is uploaded; but it
// writes over the resource as it reads it after the upload, so they must hold
// for that state too. A member replaced during the upload fails the If-Match
// naming the replaced one, a collection changed meanwhile fails the If header
// naming its former sync token, and nothing is written.
func TestProppatchFailsPreconditionsTheUploadOutlived(t *testing.T) {
	owner := &store.User{ID: 1}
	later := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	replaceMember := map[string]func(*store.Store){
		"calendar": func(s *store.Store) {
			s.Events.(*fakeEventRepo).events["5:event"] = &store.Event{CalendarID: 5, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "replaced"}
		},
		"address book": func(s *store.Store) {
			s.Contacts.(*fakeContactRepo).contacts["6:event"] = &store.Contact{AddressBookID: 6, UID: "event", ResourceName: "event", RawVCard: buildVCard("3.0", "UID:event", "FN:Replaced"), ETag: "replaced"}
		},
	}
	changeCollection := map[string]func(*store.Store){
		"calendar": func(s *store.Store) {
			s.Calendars.(*fakeCalendarRepo).calendars[5] = &store.Calendar{ID: 5, UserID: 1, Name: "Owner", UpdatedAt: later}
		},
		"address book": func(s *store.Store) {
			s.AddressBooks.(*fakeAddressBookRepo).books[6] = &store.AddressBook{ID: 6, UserID: 1, Name: "Owner", UpdatedAt: later}
		},
	}
	for _, d := range objectWriteDomains {
		kind := map[string]string{"calendar": syncKindCalendar, "address book": syncKindAddressBook}[d.name]
		id := map[string]int64{"calendar": 5, "address book": 6}[d.name]
		for _, tc := range []struct {
			name, requestURI, resourcePath string
			header, value                  string
			change                         func(*store.Store)
		}{
			{name: "member replaced", requestURI: d.collectionPath + "/event" + d.extension, resourcePath: d.collectionPath + "/event",
				header: "If-Match", value: `"event-etag"`, change: replaceMember[d.name]},
			{name: "collection changed", requestURI: d.collectionPath + "/", resourcePath: d.collectionPath,
				header: "If", value: "(<" + buildSyncToken(kind, id, time.Time{}) + ">)", change: changeCollection[d.name]},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				h, dead := proppatchConditionServer(&fakeLockRepo{}, nil)
				body := &renamingBody{Reader: strings.NewReader(conditionalNoteProppatch), rename: func() { tc.change(h.store) }}
				req := httptest.NewRequest("PROPPATCH", tc.requestURI, body)
				req.ContentLength = int64(len(conditionalNoteProppatch))
				req.Header.Set(tc.header, tc.value)
				rr := httptest.NewRecorder()
				h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), owner)))
				if rr.Code != http.StatusPreconditionFailed || noteStored(dead, tc.resourcePath) {
					t.Fatalf("status = %d, stored = %v; want 412 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
				}
			})
		}
	}
}

// A PROPPATCH attempt whose member is replaced between its reading and the
// store's write is retried against the member as it then stands, and its
// If-Match is evaluated again there: one naming the replaced member fails
// 412 rather than being applied over a replacement it never saw.
func TestProppatchRetryReevaluatesIfMatch(t *testing.T) {
	owner := &store.User{ID: 1}
	original := store.Event{CalendarID: 5, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "event-etag"}
	header := map[string]string{"If-Match": `"event-etag"`}

	// The store's own check of the member is the last read an attempt that
	// wins makes; counting the reads of one finds where it falls.
	uncontended, _ := proppatchConditionServer(&fakeLockRepo{}, nil)
	events := uncontended.store.Events.(*fakeEventRepo)
	if rr := sendConditionalProppatch(uncontended, owner, "/dav/calendars/5/event.ics", header); rr.Code != http.StatusMultiStatus {
		t.Fatalf("uncontended PROPPATCH = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	storeCheck := events.resourceLookupCount

	h, dead := proppatchConditionServer(&fakeLockRepo{}, nil)
	events = h.store.Events.(*fakeEventRepo)
	replaced := original
	replaced.ETag = "replaced"
	events.events["5:event"] = &replaced
	for range storeCheck - 1 {
		events.resourceLookupSequence = append(events.resourceLookupSequence, &original)
	}
	rr := sendConditionalProppatch(h, owner, "/dav/calendars/5/event.ics", header)
	if rr.Code != http.StatusPreconditionFailed || noteStored(dead, "/dav/calendars/5/event") {
		t.Fatalf("status = %d, stored = %v; want 412 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
	}
	if events.resourceLookupCount <= storeCheck {
		t.Fatalf("%d member reads, want the retry to read the member again after the store's check (read %d)", events.resourceLookupCount, storeCheck)
	}
}

// changingCalendarRepo stamps calendar collections with a later updated_at
// at the read numbered changeAt, as another client's write landing just
// before that read would.
type changingCalendarRepo struct {
	*fakeCalendarRepo
	reads, changeAt int
	stamp           time.Time
}

func (r *changingCalendarRepo) GetByID(ctx context.Context, id int64) (*store.Calendar, error) {
	r.reads++
	if r.reads == r.changeAt {
		changed := *r.calendars[id]
		changed.UpdatedAt = r.stamp
		r.calendars[id] = &changed
	}
	return r.fakeCalendarRepo.GetByID(ctx, id)
}

// changingAddressBookRepo is changingCalendarRepo for address books.
type changingAddressBookRepo struct {
	*fakeAddressBookRepo
	reads, changeAt int
	stamp           time.Time
}

func (r *changingAddressBookRepo) GetByID(ctx context.Context, id int64) (*store.AddressBook, error) {
	r.reads++
	if r.reads == r.changeAt {
		changed := *r.books[id]
		changed.UpdatedAt = r.stamp
		r.books[id] = &changed
	}
	return r.fakeAddressBookRepo.GetByID(ctx, id)
}

// A collection another write changes after a PROPPATCH attempt read it, but
// before the store commits the patch, is not patched over: the store refuses
// the write, and the retry evaluates the If header naming the sync token the
// attempt read against the collection as it now stands, which fails 412, and
// nothing is written.
func TestProppatchRetryReevaluatesTheSyncTokenOfACollectionChangedBeforeTheCommit(t *testing.T) {
	owner := &store.User{ID: 1}
	later := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, d := range objectWriteDomains {
		t.Run(d.name, func(t *testing.T) {
			kind := map[string]string{"calendar": syncKindCalendar, "address book": syncKindAddressBook}[d.name]
			id := map[string]int64{"calendar": 5, "address book": 6}[d.name]
			header := map[string]string{"If": "(<" + buildSyncToken(kind, id, time.Time{}) + ">)"}
			// serve sends the PROPPATCH with the collection changed at the read
			// numbered changeAt, and reports how many reads it made.
			serve := func(changeAt int) (*httptest.ResponseRecorder, *fakeDeadPropertyRepo, int) {
				h, dead := proppatchConditionServer(&fakeLockRepo{}, nil)
				var reads *int
				if d.name == "calendar" {
					repo := &changingCalendarRepo{fakeCalendarRepo: h.store.Calendars.(*fakeCalendarRepo), changeAt: changeAt, stamp: later}
					h.store.Calendars, reads = repo, &repo.reads
				} else {
					repo := &changingAddressBookRepo{fakeAddressBookRepo: h.store.AddressBooks.(*fakeAddressBookRepo), changeAt: changeAt, stamp: later}
					h.store.AddressBooks, reads = repo, &repo.reads
				}
				rr := sendConditionalProppatch(h, owner, d.collectionPath+"/", header)
				return rr, dead, *reads
			}

			// The store's own check of the collection is the last read an
			// attempt that wins makes; counting the reads of one finds it.
			rr, _, storeCheck := serve(0)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("uncontended PROPPATCH = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			rr, dead, reads := serve(storeCheck)
			if rr.Code != http.StatusPreconditionFailed || noteStored(dead, d.collectionPath) {
				t.Fatalf("status = %d, stored = %v; want 412 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
			}
			if reads <= storeCheck {
				t.Fatalf("%d collection reads, want the retry to read the collection again after the store's check (read %d)", reads, storeCheck)
			}
		})
	}
}

// unlockingLockRepo removes the lock named token at the lock read numbered
// unlockAt, as its holder's UNLOCK landing just before that read would.
type unlockingLockRepo struct {
	*fakeLockRepo
	token    string
	unlockAt int
}

func (r *unlockingLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	if r.listByResourcesCalls+1 == r.unlockAt {
		delete(r.locks, r.token)
	}
	return r.fakeLockRepo.ListByResources(ctx, paths)
}

// An If header that holds only through the requester's own lock token no
// longer holds once that lock is gone (RFC 4918 §10.4.4). A lock UNLOCKed
// after a PROPPATCH attempt evaluated the header, but before the store commits
// the patch, fails the store's check of the token the header held through,
// and the retry evaluates the header against the locks as they then stand,
// which fails 412, and nothing is written.
func TestProppatchRetryReevaluatesALockTokenUnlockedBeforeTheCommit(t *testing.T) {
	const token = "opaquelocktoken:owner"
	owner := &store.User{ID: 1}
	header := map[string]string{"If": "(<" + token + ">)"}
	for _, d := range objectWriteDomains {
		member := d.collectionPath + "/event" + d.extension
		for _, tc := range []struct {
			name, requestURI, resourcePath, lockPath, depth string
		}{
			{name: "collection", requestURI: d.collectionPath + "/", resourcePath: d.collectionPath, lockPath: d.collectionPath, depth: "0"},
			{name: "member", requestURI: member, resourcePath: d.collectionPath + "/event", lockPath: d.collectionPath + "/event", depth: "0"},
			{name: "member of a locked collection", requestURI: member, resourcePath: d.collectionPath + "/event", lockPath: d.collectionPath, depth: depthInfinity},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				// serve sends the PROPPATCH with the lock removed at the lock
				// read numbered unlockAt, and reports how many reads it made.
				serve := func(unlockAt int) (*httptest.ResponseRecorder, *fakeDeadPropertyRepo, int) {
					locks := &fakeLockRepo{locks: map[string]*store.Lock{token: {
						Token: token, ResourcePath: tc.lockPath, UserID: owner.ID,
						LockScope: "exclusive", LockType: "write", Depth: tc.depth, ExpiresAt: time.Now().Add(time.Hour),
					}}}
					h, dead := proppatchConditionServer(locks, nil)
					h.store.Locks = &unlockingLockRepo{fakeLockRepo: locks, token: token, unlockAt: unlockAt}
					rr := sendConditionalProppatch(h, owner, tc.requestURI, header)
					return rr, dead, locks.listByResourcesCalls
				}

				// The store's own check of the locks is the last lock read an
				// attempt that wins makes; counting the reads of one finds it.
				rr, _, storeCheck := serve(0)
				if rr.Code != http.StatusMultiStatus {
					t.Fatalf("uncontended PROPPATCH = %d, want 207: %s", rr.Code, rr.Body.String())
				}
				rr, dead, reads := serve(storeCheck)
				if rr.Code != http.StatusPreconditionFailed || noteStored(dead, tc.resourcePath) {
					t.Fatalf("status = %d, stored = %v; want 412 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
				}
				if reads <= storeCheck {
					t.Fatalf("%d lock reads, want the retry to read the locks again after the store's check (read %d)", reads, storeCheck)
				}
			})
		}
	}
}
