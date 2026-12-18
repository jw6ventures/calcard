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

// identityHookedLockRepo runs hook just before the lock read numbered at, as another
// client's change landing just before that read would.
type identityHookedLockRepo struct {
	*fakeLockRepo
	at   int
	hook func()
}

func (r *identityHookedLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	if r.listByResourcesCalls+1 == r.at {
		r.hook()
	}
	return r.fakeLockRepo.ListByResources(ctx, paths)
}

// bindCalendarNames binds each calendar of withdrawnLockServer to the display
// name given, which is the segment that addresses it.
func bindCalendarNames(h *DavServer, names map[int64]string) {
	calendars := h.store.Calendars.(*fakeCalendarRepo)
	calendars.accessible = nil
	for id, name := range names {
		calendars.calendars[id].Name = name
		calendars.accessible = append(calendars.accessible, store.CalendarAccess{Calendar: *calendars.calendars[id]})
	}
}

// addLegacyAndExactMember stores, in withdrawnLockServer's collection for
// domain, the member a legacy name x answers for at <collection>/x.txt, and
// returns a func that stores the member named x.txt exactly, which the URL
// names from then on.
func addLegacyAndExactMember(h *DavServer, domain string) (addExact func()) {
	if domain == "calendar" {
		events := h.store.Events.(*fakeEventRepo)
		events.events["5:legacy-x"] = &store.Event{ID: 8, CalendarID: 5, UID: "legacy-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("legacy-x")), ETag: "x-etag"}
		return func() {
			events.events["5:new-x"] = &store.Event{ID: 9, CalendarID: 5, UID: "new-x", ResourceName: "x.txt", RawICAL: buildCalendarObject(buildVEvent("new-x")), ETag: "new-etag"}
		}
	}
	contacts := h.store.Contacts.(*fakeContactRepo)
	contacts.contacts["6:legacy-x"] = &store.Contact{ID: 8, AddressBookID: 6, UID: "legacy-x", ResourceName: "x", RawVCard: buildVCard("3.0", "UID:legacy-x", "FN:X"), ETag: "x-etag"}
	return func() {
		contacts.contacts["6:new-x"] = &store.Contact{ID: 9, AddressBookID: 6, UID: "new-x", ResourceName: "x.txt", RawVCard: buildVCard("3.0", "UID:new-x", "FN:New"), ETag: "new-etag"}
	}
}

func proppatchDuringUpload(h *DavServer, requestURI string, header map[string]string, change func()) *httptest.ResponseRecorder {
	body := &renamingBody{Reader: strings.NewReader(conditionalNoteProppatch), rename: change}
	req := httptest.NewRequest("PROPPATCH", requestURI, body)
	req.ContentLength = int64(len(conditionalNoteProppatch))
	for key, value := range header {
		req.Header.Set(key, value)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1})))
	return rr
}

// A PROPPATCH of /dav/calendars/5/x.txt first resolved to the legacy member
// x. A member stored as x.txt during the upload is what the URL names when the
// update is written, so its properties are the ones patched, and the If-Match
// naming x's entity tag fails against it: the member authorized, the
// validators and the property path are all read from one resolution.
func TestProppatchAfterUploadPatchesTheMemberTheRequestURINowNames(t *testing.T) {
	for _, d := range objectWriteDomains {
		requestURI := d.collectionPath + "/x.txt"
		t.Run(d.name+"/unconditional", func(t *testing.T) {
			h, _ := withdrawnLockServer()
			addExact := addLegacyAndExactMember(h, d.name)
			rr := proppatchDuringUpload(h, requestURI, nil, addExact)
			dead := h.store.DeadProperties.(*fakeDeadPropertyRepo)
			if rr.Code != http.StatusMultiStatus || !noteStored(dead, d.collectionPath+"/x.txt") || noteStored(dead, d.collectionPath+"/x") {
				t.Fatalf("status = %d, stored = %v; want 207 storing X:note on x.txt only: %s", rr.Code, dead.properties, rr.Body.String())
			}
		})
		t.Run(d.name+"/If-Match of the legacy member", func(t *testing.T) {
			h, _ := withdrawnLockServer()
			addExact := addLegacyAndExactMember(h, d.name)
			rr := proppatchDuringUpload(h, requestURI, map[string]string{"If-Match": `"x-etag"`}, addExact)
			dead := h.store.DeadProperties.(*fakeDeadPropertyRepo)
			if rr.Code != http.StatusPreconditionFailed || len(dead.properties) != 0 {
				t.Fatalf("status = %d, stored = %v; want 412 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
			}
		})
	}
}

// A PROPPATCH whose collection segment is bound to another calendar during
// the upload is refused 409, as a PUT retry finding its collection rebound
// is: it would otherwise patch a collection the request was never
// authorized or checked against.
func TestProppatchRefusesACollectionRenamedDuringUpload(t *testing.T) {
	for _, requestURI := range []string{"/dav/calendars/work/", "/dav/calendars/work/event.ics"} {
		t.Run(requestURI, func(t *testing.T) {
			h, _ := withdrawnLockServer()
			h.store.Events.(*fakeEventRepo).events["7:event"] = &store.Event{CalendarID: 7, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "event-etag"}
			bindCalendarNames(h, map[int64]string{5: "work", 7: "other"})
			rr := proppatchDuringUpload(h, requestURI, nil, func() { bindCalendarNames(h, map[int64]string{5: "old", 7: "work"}) })
			dead := h.store.DeadProperties.(*fakeDeadPropertyRepo)
			calendars := h.store.Calendars.(*fakeCalendarRepo).calendars
			if rr.Code != http.StatusConflict || len(dead.properties) != 0 || calendars[5].Name != "old" || calendars[7].Name != "work" {
				t.Fatalf("status = %d, stored = %v; want 409 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
			}
		})
	}
}

// RFC 4918 §7: a write to a locked resource without its token fails 423, a
// decision made before the request's own conditions are evaluated. A member
// or collection changed and locked by another principal during the upload
// therefore answers 423 on the attempt after the upload, not the 412 its
// stale validator would give.
func TestProppatchAfterUploadAdmitsLocksBeforeConditions(t *testing.T) {
	later := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, d := range objectWriteDomains {
		kind := map[string]string{"calendar": syncKindCalendar, "address book": syncKindAddressBook}[d.name]
		id := map[string]int64{"calendar": 5, "address book": 6}[d.name]
		for _, tc := range []struct {
			name, requestURI, lockPath, resourcePath string
			header                                   map[string]string
			change                                   func(h *DavServer)
		}{
			{name: "member", requestURI: d.collectionPath + "/event" + d.extension, lockPath: d.collectionPath + "/event", resourcePath: d.collectionPath + "/event",
				header: map[string]string{"If-Match": `"event-etag"`},
				change: func(h *DavServer) {
					if d.name == "calendar" {
						h.store.Events.(*fakeEventRepo).events["5:event"].ETag = "replaced"
					} else {
						h.store.Contacts.(*fakeContactRepo).contacts["6:event"].ETag = "replaced"
					}
				}},
			{name: "collection", requestURI: d.collectionPath + "/", lockPath: d.collectionPath, resourcePath: d.collectionPath,
				header: map[string]string{"If": "(<" + buildSyncToken(kind, id, time.Time{}) + ">)"},
				change: func(h *DavServer) {
					if d.name == "calendar" {
						h.store.Calendars.(*fakeCalendarRepo).calendars[5].UpdatedAt = later
					} else {
						h.store.AddressBooks.(*fakeAddressBookRepo).books[6].UpdatedAt = later
					}
				}},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				h, locks := withdrawnLockServer()
				rr := proppatchDuringUpload(h, tc.requestURI, tc.header, func() {
					tc.change(h)
					locks.locks["opaquelocktoken:foreign"] = &store.Lock{
						Token: "opaquelocktoken:foreign", ResourcePath: tc.lockPath, UserID: 2,
						LockScope: "exclusive", LockType: "write", Depth: "0", ExpiresAt: time.Now().Add(time.Hour),
					}
				})
				if rr.Code != http.StatusLocked || noteStored(h.store.DeadProperties.(*fakeDeadPropertyRepo), tc.resourcePath) {
					t.Fatalf("status = %d; want 423 and nothing stored: %s", rr.Code, rr.Body.String())
				}
			})
		}
	}
}

// If-Unmodified-Since is evaluated against the member's modification date,
// so the store's guard carries that date too: a member rewritten with the
// same content after the attempt read it, but before the commit, is not
// patched under a condition decided on its former date. The retry evaluates
// the condition against the new date and fails 412.
func TestProppatchStoreGuardsTheModificationDateItsConditionsRead(t *testing.T) {
	owner := &store.User{ID: 1}
	before := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	header := map[string]string{"If-Unmodified-Since": before.Add(30 * time.Minute).Format(http.TimeFormat)}
	// member stores the member as of modified in h and returns its lookup
	// count, and a func scripting the first n lookups to answer the member as
	// of before.
	member := func(h *DavServer, domain string, modified time.Time) (*int, func(n int)) {
		if domain == "calendar" {
			events := h.store.Events.(*fakeEventRepo)
			original := store.Event{ID: 4, CalendarID: 5, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "event-etag", LastModified: before}
			stored := original
			stored.LastModified = modified
			events.events["5:event"] = &stored
			return &events.resourceLookupCount, func(n int) {
				for range n {
					events.resourceLookupSequence = append(events.resourceLookupSequence, &original)
				}
			}
		}
		contacts := h.store.Contacts.(*fakeContactRepo)
		original := store.Contact{ID: 4, AddressBookID: 6, UID: "event", ResourceName: "event", RawVCard: buildVCard("3.0", "UID:event", "FN:Event"), ETag: "event-etag", LastModified: before}
		stored := original
		stored.LastModified = modified
		contacts.contacts["6:event"] = &stored
		return &contacts.resourceLookupCount, func(n int) {
			for range n {
				contacts.resourceLookupSequence = append(contacts.resourceLookupSequence, &original)
			}
		}
	}
	for _, d := range objectWriteDomains {
		t.Run(d.name, func(t *testing.T) {
			requestURI := d.collectionPath + "/event" + d.extension
			uncontended, _ := proppatchConditionServer(&fakeLockRepo{}, nil)
			lookups, _ := member(uncontended, d.name, before)
			if rr := sendConditionalProppatch(uncontended, owner, requestURI, header); rr.Code != http.StatusMultiStatus {
				t.Fatalf("uncontended PROPPATCH = %d, want 207: %s", rr.Code, rr.Body.String())
			}
			storeCheck := *lookups

			h, dead := proppatchConditionServer(&fakeLockRepo{}, nil)
			_, script := member(h, d.name, before.Add(time.Hour))
			script(storeCheck - 1)
			rr := sendConditionalProppatch(h, owner, requestURI, header)
			if rr.Code != http.StatusPreconditionFailed || noteStored(dead, d.collectionPath+"/event") {
				t.Fatalf("status = %d, stored = %v; want 412 and nothing stored: %s", rr.Code, dead.properties, rr.Body.String())
			}
		})
	}
}

// contestedLockRetry sends a request whose If header holds through user 1's
// lock on lockURI or, failing that, through an always-true list, first
// uncontended to find the store's own lock check, then with change run at
// that check alongside the lock's withdrawal, which makes the store refuse
// the first attempt and the request retry. It returns the contested answer.
func contestedLockRetry(t *testing.T, setup func(h *DavServer), lockURI, lockDepth string, send func(h *DavServer, ifHeader string) *httptest.ResponseRecorder, change func(h *DavServer)) (*DavServer, *httptest.ResponseRecorder) {
	t.Helper()
	serve := func(storeCheck int) (*DavServer, *httptest.ResponseRecorder, int) {
		h, locks := withdrawnLockServer()
		setup(h)
		token := lockFor(t, h, lockURI, lockDepth, exclusiveWriteLockBody)
		locks.listByResourcesCalls = 0
		if storeCheck > 0 {
			h.store.Locks = &identityHookedLockRepo{fakeLockRepo: locks, at: storeCheck, hook: func() {
				delete(locks.locks, token)
				change(h)
			}}
		}
		rr := send(h, "(<"+token+">) (Not <opaquelocktoken:never>)")
		return h, rr, locks.listByResourcesCalls
	}
	_, rr, storeCheck := serve(0)
	if rr.Code >= http.StatusMultipleChoices {
		t.Fatalf("uncontended request = %d, want success: %s", rr.Code, rr.Body.String())
	}
	h, rr, _ := serve(storeCheck)
	return h, rr
}

func sendWithIf(method, requestURI, body string) func(*DavServer, string) *httptest.ResponseRecorder {
	return func(h *DavServer, ifHeader string) *httptest.ResponseRecorder {
		return withdrawnLockRequest(h, method, requestURI, body, map[string]string{"If": ifHeader})
	}
}

// An ACL of /dav/calendars/5/x.txt first resolved to the legacy member x; a
// member stored as x.txt before a lock it held through was withdrawn is what
// the retry finds the URL naming, so the retry replaces x.txt's ACL, not x's.
func TestACLRetryReplacesTheACLOfTheMemberTheRequestURINowNames(t *testing.T) {
	var addExact func()
	h, rr := contestedLockRetry(t, func(h *DavServer) { addExact = addLegacyAndExactMember(h, "calendar") },
		"/dav/calendars/5/", depthInfinity, sendWithIf("ACL", "/dav/calendars/5/x.txt", grantReadACLBody), func(*DavServer) { addExact() })
	entries := h.store.ACLEntries.(*fakeACLRepo).entries
	if rr.Code != http.StatusOK || len(entries) == 0 {
		t.Fatalf("status = %d, entries = %v; want 200 and the ACL set: %s", rr.Code, entries, rr.Body.String())
	}
	for _, entry := range entries {
		if entry.ResourcePath != "/dav/calendars/5/x.txt" {
			t.Fatalf("ACL entry set at %s, want /dav/calendars/5/x.txt", entry.ResourcePath)
		}
	}
}

// Retries of ACL and DELETE keep the collection their Request-URI first
// resolved to: once its segment names another collection the retry answers
// 409, rather than writing to a collection it never authorized and whose If
// header alternative merely still holds.
func TestRetriesRefuseACollectionRenamedBeforeTheCommit(t *testing.T) {
	nameBooks := func(h *DavServer, names map[int64]string) {
		for id, name := range names {
			h.store.AddressBooks.(*fakeAddressBookRepo).books[id].Name = name
		}
	}
	rebind := func(h *DavServer) {
		bindCalendarNames(h, map[int64]string{5: "old", 7: "work"})
		nameBooks(h, map[int64]string{6: "old", 8: "work"})
	}
	setup := func(h *DavServer) {
		h.store.Events.(*fakeEventRepo).events["7:event"] = &store.Event{CalendarID: 7, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "event-etag"}
		bindCalendarNames(h, map[int64]string{5: "work", 7: "other"})
		h.store.AddressBooks.(*fakeAddressBookRepo).books[8] = &store.AddressBook{ID: 8, UserID: 1, Name: "other"}
		h.store.Contacts.(*fakeContactRepo).contacts["8:event"] = &store.Contact{AddressBookID: 8, UID: "event", ResourceName: "event", RawVCard: buildVCard("3.0", "UID:event", "FN:Event"), ETag: "event-etag"}
		nameBooks(h, map[int64]string{6: "work"})
	}
	aclChanged := func(h *DavServer) bool { return len(h.store.ACLEntries.(*fakeACLRepo).entries) != 0 }
	for _, tc := range []struct {
		name, lockURI, lockDepth string
		send                     func(*DavServer, string) *httptest.ResponseRecorder
		changed                  func(*DavServer) bool
	}{
		{name: "ACL member", lockURI: "/dav/calendars/work/", lockDepth: depthInfinity, send: sendWithIf("ACL", "/dav/calendars/work/event.ics", grantReadACLBody),
			changed: func(h *DavServer) bool { return len(h.store.ACLEntries.(*fakeACLRepo).entries) != 0 }},
		{name: "ACL collection", lockURI: "/dav/calendars/work/", lockDepth: "0", send: sendWithIf("ACL", "/dav/calendars/work/", grantReadACLBody),
			changed: func(h *DavServer) bool { return len(h.store.ACLEntries.(*fakeACLRepo).entries) != 0 }},
		{name: "DELETE collection", lockURI: "/dav/calendars/work/", lockDepth: "0", send: sendWithIf(http.MethodDelete, "/dav/calendars/work/", ""),
			changed: func(h *DavServer) bool {
				return len(h.store.CalendarCollections.(*recordingCalendarCollectionBackend).transfers) != 0
			}},
		{name: "DELETE member", lockURI: "/dav/calendars/work/event.ics", lockDepth: "0", send: sendWithIf(http.MethodDelete, "/dav/calendars/work/event.ics", ""),
			changed: func(h *DavServer) bool {
				events := h.store.Events.(*fakeEventRepo).events
				return events["5:event"] == nil || events["7:event"] == nil
			}},
		{name: "ACL address book member", lockURI: "/dav/addressbooks/work/", lockDepth: depthInfinity, send: sendWithIf("ACL", "/dav/addressbooks/work/event.vcf", grantReadACLBody),
			changed: aclChanged},
		{name: "DELETE address book member", lockURI: "/dav/addressbooks/work/event.vcf", lockDepth: "0", send: sendWithIf(http.MethodDelete, "/dav/addressbooks/work/event.vcf", ""),
			changed: func(h *DavServer) bool {
				contacts := h.store.Contacts.(*fakeContactRepo).contacts
				return contacts["6:event"] == nil || contacts["8:event"] == nil
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, rr := contestedLockRetry(t, setup, tc.lockURI, tc.lockDepth, tc.send, rebind)
			if rr.Code != http.StatusConflict || tc.changed(h) {
				t.Fatalf("status = %d, changed = %v; want 409 and nothing changed: %s", rr.Code, tc.changed(h), rr.Body.String())
			}
		})
	}
}

// An ACL retry whose collection segment now names another calendar answers the
// same whether or not that calendar holds the member the URL names, so the
// retry discloses nothing of a collection it never authorized.
func TestACLRetryOnARebindAnswersAlikeForMissingAndExistingMembers(t *testing.T) {
	send := func(withMember bool) *httptest.ResponseRecorder {
		setup := func(h *DavServer) {
			if withMember {
				h.store.Events.(*fakeEventRepo).events["7:event"] = &store.Event{CalendarID: 7, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "event-etag"}
			}
			bindCalendarNames(h, map[int64]string{5: "work", 7: "other"})
		}
		rebind := func(h *DavServer) { bindCalendarNames(h, map[int64]string{5: "old", 7: "work"}) }
		_, rr := contestedLockRetry(t, setup, "/dav/calendars/work/", depthInfinity, sendWithIf("ACL", "/dav/calendars/work/event.ics", grantReadACLBody), rebind)
		return rr
	}
	missing, existing := send(false), send(true)
	if missing.Code != http.StatusConflict || missing.Code != existing.Code || missing.Body.String() != existing.Body.String() {
		t.Fatalf("missing member: %d %q; existing member: %d %q; want identical 409s", missing.Code, missing.Body.String(), existing.Code, existing.Body.String())
	}
}
