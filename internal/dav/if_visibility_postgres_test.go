package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// aclPathReadMutation runs mutate after each read of the ACL entries stored at
// path.
type aclPathReadMutation struct {
	store.ACLRepository
	path   string
	mutate func() error
}

func (r *aclPathReadMutation) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	entries, err := r.ACLRepository.ListByResources(ctx, paths)
	if err == nil && slices.Contains(paths, r.path) {
		err = r.mutate()
	}
	return entries, err
}

func (r *aclPathReadMutation) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	return leadingACLEntries(ctx, r.ListByResources, paths, maxEntries)
}

// What an If header list tagged with another principal's resource matches
// depends on whether the requester may read it: its entity tag or sync token
// where they may, and no state where they may not (RFC 3744 §3.1). A write
// admitted by such a list relies on that decision as much as on the state it
// matched: read access revoked after a list matching the resource's state was
// evaluated, or granted after a list ruling that state out was evaluated
// against the resource concealed, fails the write, which evaluates its If
// header again and answers 412 with nothing written. Left alone, the tagged
// resource's ACL lets the write through, and so does an ACL change that
// leaves the requester's access as it was, which the write does not even
// evaluate its If header again for: only the decision is pinned, so the
// write tells the requester nothing more of an ACL they may not read.
func TestPostgres_WriteRelyingOnATaggedResourcesVisibilityFailsOnceItChanges(t *testing.T) {
	type target struct {
		// tag is the tagged URL, grantPath where the owner's ACL grants or
		// grants no read of it, and condition the list naming its entity tag
		// or sync token, given the seeded collection and member. An ACL
		// write through the store moves a collection's sync token as well,
		// which a list naming it relies on already; with direct the entries
		// at a collection are written in SQL, so only the decision moves.
		name      string
		tag       func(collectionID int64) string
		grantPath func(collectionID int64) string
		condition func(db *store.Store, collectionID int64, negated bool) string
		book      bool
		direct    bool
	}
	not := func(negated bool) string {
		if negated {
			return "Not "
		}
		return ""
	}
	calendarCollection := func(id int64) string { return fmt.Sprintf("/dav/calendars/%d", id) }
	bookCollection := func(id int64) string { return fmt.Sprintf("/dav/addressbooks/%d", id) }
	targets := []target{
		{
			name:      "calendar",
			tag:       func(id int64) string { return calendarCollection(id) + "/" },
			grantPath: calendarCollection,
			condition: func(db *store.Store, id int64, negated bool) string {
				cal, err := db.Calendars.GetByID(context.Background(), id)
				if err != nil {
					panic(err)
				}
				return fmt.Sprintf("(%s<%s>)", not(negated), buildSyncToken(syncKindCalendar, cal.ID, cal.UpdatedAt))
			},
			direct: true,
		},
		{
			name:      "calendar member",
			tag:       func(id int64) string { return calendarCollection(id) + "/b.ics" },
			grantPath: func(id int64) string { return store.MemberStatePath(calendarCollection(id), "b") },
			condition: func(_ *store.Store, _ int64, negated bool) string {
				return fmt.Sprintf(`(%s["etag-b"])`, not(negated))
			},
		},
		{
			name:      "address book",
			tag:       func(id int64) string { return bookCollection(id) + "/" },
			grantPath: bookCollection,
			condition: func(db *store.Store, id int64, negated bool) string {
				book, err := db.AddressBooks.GetByID(context.Background(), id)
				if err != nil {
					panic(err)
				}
				return fmt.Sprintf("(%s<%s>)", not(negated), buildSyncToken(syncKindAddressBook, book.ID, book.UpdatedAt))
			},
			book:   true,
			direct: true,
		},
		{
			name:      "address book member",
			tag:       func(id int64) string { return bookCollection(id) + "/b.vcf" },
			grantPath: func(id int64) string { return store.MemberStatePath(bookCollection(id), "b") },
			condition: func(_ *store.Store, _ int64, negated bool) string {
				return fmt.Sprintf(`(%s["etag-b"])`, not(negated))
			},
			book: true,
		},
		{
			name:      "calendar member read through its calendar",
			tag:       func(id int64) string { return calendarCollection(id) + "/b.ics" },
			grantPath: calendarCollection,
			condition: func(_ *store.Store, _ int64, negated bool) string {
				return fmt.Sprintf(`(%s["etag-b"])`, not(negated))
			},
		},
		{
			name:      "address book member read through its address book",
			tag:       func(id int64) string { return bookCollection(id) + "/b.vcf" },
			grantPath: bookCollection,
			condition: func(_ *store.Store, _ int64, negated bool) string {
				return fmt.Sprintf(`(%s["etag-b"])`, not(negated))
			},
			book: true,
		},
	}
	type write struct {
		name string
		// send makes the write as requester, whose own calendar is mine,
		// and written reports whether it took effect.
		send    func(h *DavServer, requester *store.User, mine int64, ifHeader string) *httptest.ResponseRecorder
		written func(t *testing.T, db *store.Store, requester *store.User, mine int64) bool
		want    int
	}
	writes := []write{
		{
			name: "MKCOL",
			send: func(h *DavServer, requester *store.User, _ int64, ifHeader string) *httptest.ResponseRecorder {
				return serveRetryRequest(h, requester, "MKCOL", "/dav/addressbooks/New/", "", map[string]string{"If": ifHeader})
			},
			written: func(t *testing.T, db *store.Store, requester *store.User, _ int64) bool {
				books, err := db.AddressBooks.ListByUser(context.Background(), requester.ID)
				if err != nil {
					t.Fatal(err)
				}
				return slices.ContainsFunc(books, func(book store.AddressBook) bool { return book.Name == "New" })
			},
			want: http.StatusCreated,
		},
		{
			name: "PROPPATCH",
			send: func(h *DavServer, requester *store.User, mine int64, ifHeader string) *httptest.ResponseRecorder {
				return serveRetryRequest(h, requester, "PROPPATCH", fmt.Sprintf("/dav/calendars/%d/a.ics", mine), conditionalNoteProppatch, map[string]string{"If": ifHeader})
			},
			written: func(t *testing.T, db *store.Store, _ *store.User, mine int64) bool {
				props, err := db.DeadProperties.ListByResources(context.Background(), []string{fmt.Sprintf("/dav/calendars/%d/a", mine)})
				if err != nil {
					t.Fatal(err)
				}
				return len(props) != 0
			},
			want: http.StatusMultiStatus,
		},
	}
	// Each serve seeds principals and collections of its own, so every
	// subtest shares one schema; one schema per serve made this the slowest
	// test of the package against a disk-backed PostgreSQL.
	shared := newDAVPostgresStore(t)
	fixtures := 0
	for _, tg := range targets {
		for _, w := range writes {
			for _, mode := range []struct {
				name string
				// revoked starts the requester with read, which the change
				// revokes; otherwise the change grants read, to the
				// requester unless other, to another principal whose access
				// decides nothing the requester observes.
				revoked, other bool
			}{
				{name: "read revoked after a list matching its state", revoked: true},
				{name: "read granted after a list ruling out its concealed state"},
				{name: "read granted to another principal", other: true},
			} {
				revoked := mode.revoked
				t.Run(tg.name+"/"+w.name+"/"+mode.name, func(t *testing.T) {
					// serve sends the write with the tagged resource's read
					// access flipped right after the read of its ACL numbered
					// changeAt, none when 0, and returns the answer, whether
					// the write took effect and how often that ACL was read.
					serve := func(changeAt int) (*httptest.ResponseRecorder, bool, int) {
						ctx := context.Background()
						// db is the shared store with its own ACL repository
						// below, so one serve's mutation hook sees no other's.
						copied := *shared
						db := &copied
						fixtures++
						owner, err := db.Users.UpsertOAuthUser(ctx, fmt.Sprintf("owner-%d", fixtures), fmt.Sprintf("owner-%d@example.test", fixtures), "", "")
						if err != nil {
							t.Fatal(err)
						}
						requester, err := db.Users.UpsertOAuthUser(ctx, fmt.Sprintf("requester-%d", fixtures), fmt.Sprintf("requester-%d@example.test", fixtures), "", "")
						if err != nil {
							t.Fatal(err)
						}
						mine, err := db.Calendars.Create(ctx, store.Calendar{UserID: requester.ID, Name: "Mine"})
						if err != nil {
							t.Fatal(err)
						}
						if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: mine.ID, UID: "a", ResourceName: "a", RawICAL: buildCalendarObject(buildVEvent("a")), ETag: "etag-a"}); err != nil {
							t.Fatal(err)
						}
						var collectionID int64
						if tg.book {
							book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Theirs"})
							if err != nil {
								t.Fatal(err)
							}
							if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "b", ResourceName: "b", RawVCard: buildVCard("3.0", "UID:b", "FN:B"), ETag: "etag-b"}); err != nil {
								t.Fatal(err)
							}
							collectionID = book.ID
						} else {
							cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Theirs"})
							if err != nil {
								t.Fatal(err)
							}
							if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "b", ResourceName: "b", RawICAL: buildCalendarObject(buildVEvent("b")), ETag: "etag-b"}); err != nil {
								t.Fatal(err)
							}
							collectionID = cal.ID
						}
						grantPath := tg.grantPath(collectionID)
						grantee := acl.PrincipalHref(requester.ID)
						if mode.other {
							grantee = acl.PrincipalHref(requester.ID + owner.ID + 1)
						}
						grant := []store.ACLEntry{{PrincipalHref: grantee, IsGrant: true, Privilege: "read"}}
						acls := db.ACLEntries
						if revoked {
							if err := acls.SetACL(ctx, grantPath, grant); err != nil {
								t.Fatal(err)
							}
						}
						ifHeader := "<" + tg.tag(collectionID) + "> " + tg.condition(db, collectionID, !revoked)
						reads := 0
						db.ACLEntries = &aclPathReadMutation{ACLRepository: acls, path: grantPath, mutate: func() error {
							reads++
							if reads != changeAt {
								return nil
							}
							switch {
							case tg.direct && revoked:
								return execRetrySQLErr(ctx, db, `DELETE FROM acl_entries WHERE resource_path = $1`, grantPath)
							case tg.direct:
								return execRetrySQLErr(ctx, db, `INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order) VALUES ($1, $2, TRUE, 'read', 0)`, grantPath, grantee)
							case revoked:
								return acls.SetACL(ctx, grantPath, nil)
							}
							return acls.SetACL(ctx, grantPath, grant)
						}}
						h := NewDavServer(Options{Store: db})
						rr := w.send(h, requester, mine.ID, ifHeader)
						return rr, w.written(t, db, requester, mine.ID), reads
					}

					rr, written, reads := serve(0)
					if rr.Code != w.want || !written || reads == 0 {
						t.Fatalf("uncontended %s = %d, written = %v after %d reads of the tagged resource's ACL; want %d and written: %s", w.name, rr.Code, written, reads, w.want, rr.Body.String())
					}
					// The last read of the tagged resource's ACL a committing
					// request makes is its final evaluation of the If header.
					uncontended := reads
					rr, written, reads = serve(uncontended)
					if mode.other {
						// Nothing the requester observes changed: the write
						// commits without evaluating its If header again.
						if rr.Code != w.want || !written || reads != uncontended {
							t.Fatalf("%s = %d, written = %v after %d reads of the tagged resource's ACL; want %d, written and %d reads: %s", w.name, rr.Code, written, reads, w.want, uncontended, rr.Body.String())
						}
						return
					}
					if rr.Code != http.StatusPreconditionFailed || written {
						t.Fatalf("%s = %d, written = %v; want 412 and nothing written: %s", w.name, rr.Code, written, rr.Body.String())
					}
				})
			}
		}
	}
}

// A LOCK refresh, an UNLOCK and a LOCK whose body refreshes the requester's
// own lock read the Request-URI's state as a tagged resource's is read, and
// guard no ACL decision of their own on it: a list naming the member's entity
// tag holds only while the requester may read it. Read denied on the member
// after the header's last evaluation fails the request, which leaves the lock
// as it was.
func TestPostgres_LockRequestRelyingOnTheRequestURIsVisibilityFailsOnceItChanges(t *testing.T) {
	const exclusiveWriteLockBody = `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	const token = "opaquelocktoken:visibility"
	for _, tc := range []struct {
		name   string
		method string
		body   string
		header map[string]string
		want   int
		// done reports whether the request took effect on lock, nil once
		// it is removed.
		done func(lock *store.Lock) bool
	}{
		{
			name: "refresh", method: "LOCK",
			header: map[string]string{"If": `(<` + token + `> ["etag-b"])`, "Timeout": "Second-3600"},
			want:   http.StatusOK,
			done:   func(lock *store.Lock) bool { return lock != nil && lock.TimeoutSeconds == 3600 },
		},
		{
			name: "refresh resending its lockinfo", method: "LOCK", body: exclusiveWriteLockBody,
			header: map[string]string{"If": `(<` + token + `> ["etag-b"])`, "Timeout": "Second-3600"},
			want:   http.StatusOK,
			done:   func(lock *store.Lock) bool { return lock != nil && lock.TimeoutSeconds == 3600 },
		},
		{
			name: "UNLOCK", method: "UNLOCK",
			header: map[string]string{"If": `(<` + token + `> ["etag-b"])`, "Lock-Token": "<" + token + ">"},
			want:   http.StatusNoContent,
			done:   func(lock *store.Lock) bool { return lock == nil },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// serve sends the request with read on b denied to the
			// requester right after the read of b's ACL numbered denyAt,
			// none when 0, and returns the answer, whether it took effect
			// and how often b's ACL was read.
			serve := func(denyAt int) (*httptest.ResponseRecorder, bool, int) {
				ctx := context.Background()
				db := newDAVPostgresStore(t)
				owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				requester, err := db.Users.UpsertOAuthUser(ctx, "requester", "requester@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Shared"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "b", ResourceName: "b", RawICAL: buildCalendarObject(buildVEvent("b")), ETag: "etag-b"}); err != nil {
					t.Fatal(err)
				}
				collection := fmt.Sprintf("/dav/calendars/%d", cal.ID)
				member := store.MemberStatePath(collection, "b")
				if err := db.ACLEntries.SetACL(ctx, collection, []store.ACLEntry{{PrincipalHref: acl.PrincipalHref(requester.ID), IsGrant: true, Privilege: "all"}}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Locks.Create(ctx, store.Lock{
					Token: token, ResourcePath: member, UserID: requester.ID, LockScope: "exclusive", LockType: "write",
					Depth: "0", TimeoutSeconds: 100, ExpiresAt: time.Now().Add(100 * time.Second),
				}); err != nil {
					t.Fatal(err)
				}
				acls := db.ACLEntries
				reads := 0
				db.ACLEntries = &aclPathReadMutation{ACLRepository: acls, path: member, mutate: func() error {
					reads++
					if reads != denyAt {
						return nil
					}
					return acls.SetACL(ctx, member, []store.ACLEntry{{PrincipalHref: acl.PrincipalHref(requester.ID), IsGrant: false, Privilege: "read"}})
				}}
				h := NewDavServer(Options{Store: db})
				rr := serveRetryRequest(h, requester, tc.method, collection+"/b.ics", tc.body, tc.header)
				stored, err := db.Locks.GetByToken(ctx, token)
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					t.Fatal(err)
				}
				return rr, tc.done(stored), reads
			}

			rr, done, reads := serve(0)
			if rr.Code != tc.want || !done || reads == 0 {
				t.Fatalf("uncontended %s = %d, done = %v after %d reads of b's ACL; want %d and done: %s", tc.name, rr.Code, done, reads, tc.want, rr.Body.String())
			}
			rr, done, _ = serve(reads)
			if rr.Code != http.StatusPreconditionFailed || done {
				t.Fatalf("%s = %d, done = %v; want 412 and the lock as it was: %s", tc.name, rr.Code, done, rr.Body.String())
			}
		})
	}
}

// accessReadMutation runs mutate once, right after the first read of the
// requester's stored access to calendar id.
type accessReadMutation struct {
	store.CalendarRepository
	id     int64
	mutate func() error
	done   bool
}

func (r *accessReadMutation) GetAccessible(ctx context.Context, calendarID, userID int64) (*store.CalendarAccess, error) {
	access, err := r.CalendarRepository.GetAccessible(ctx, calendarID, userID)
	if err == nil && calendarID == r.id && !r.done {
		r.done = true
		err = r.mutate()
	}
	return access, err
}

// A calendar's read is decided from the requester's stored access, read
// before its ACL entries: read revoked in between leaves the access granting
// it over entries that no longer do. The write pins no decision its entries
// do not make, so it evaluates its If header again from fresh reads, which
// conceal the calendar's sync token, and answers 412.
func TestPostgres_WriteRelyingOnACalendarsReadDecidedOverEntriesThatChangedFailsOnceItChanged(t *testing.T) {
	ctx := context.Background()
	db := newDAVPostgresStore(t)
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	requester, err := db.Users.UpsertOAuthUser(ctx, "requester", "requester@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Shared"})
	if err != nil {
		t.Fatal(err)
	}
	collection := fmt.Sprintf("/dav/calendars/%d", cal.ID)
	if err := db.ACLEntries.SetACL(ctx, collection, []store.ACLEntry{{PrincipalHref: acl.PrincipalHref(requester.ID), IsGrant: true, Privilege: "read"}}); err != nil {
		t.Fatal(err)
	}
	shared, err := db.Calendars.GetByID(ctx, cal.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Removed in SQL, the entries leave the calendar's sync token as it was.
	db.Calendars = &accessReadMutation{CalendarRepository: db.Calendars, id: cal.ID, mutate: func() error {
		return execRetrySQLErr(ctx, db, `DELETE FROM acl_entries WHERE resource_path = $1`, collection)
	}}
	h := NewDavServer(Options{Store: db})
	ifHeader := fmt.Sprintf("<%s/> (<%s>)", collection, buildSyncToken(syncKindCalendar, shared.ID, shared.UpdatedAt))
	rr := serveRetryRequest(h, requester, "MKCOL", "/dav/addressbooks/New/", "", map[string]string{"If": ifHeader})
	books, err := db.AddressBooks.ListByUser(ctx, requester.ID)
	if err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusPreconditionFailed || len(books) != 0 {
		t.Fatalf("MKCOL = %d with %d address books; want 412 and none created: %s", rr.Code, len(books), rr.Body.String())
	}
}

// A principal is no calendar or address book, so a list tagged with one pins
// no read decision: none is made of it, even where an address book's ID
// spells the principal's, and the write reads no ACL for it.
func TestPostgres_WriteRelyingOnATaggedPrincipalPinsNoVisibility(t *testing.T) {
	ctx := context.Background()
	db := newDAVPostgresStore(t)
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	requester, err := db.Users.UpsertOAuthUser(ctx, "requester", "requester@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := execRetrySQLErr(ctx, db, `INSERT INTO address_books (id, user_id, name) VALUES ($1, $2, 'Spelled')`, requester.ID, owner.ID); err != nil {
		t.Fatal(err)
	}
	principal := fmt.Sprintf("/dav/principals/%d", requester.ID)
	reads := 0
	db.ACLEntries = &aclPathReadMutation{ACLRepository: db.ACLEntries, path: principal, mutate: func() error {
		reads++
		return nil
	}}
	h := NewDavServer(Options{Store: db})
	rr := serveRetryRequest(h, requester, "MKCOL", "/dav/addressbooks/New/", "", map[string]string{"If": "<" + principal + `/> (Not ["x"])`})
	if rr.Code != http.StatusCreated || reads != 0 {
		t.Fatalf("MKCOL = %d after %d reads of the principal's ACL; want 201 and none: %s", rr.Code, reads, rr.Body.String())
	}
}

// A list tagged with a member URL the requester may not read is matched
// against no state (RFC 3744 §3.1), and the URL can reach another member, one
// stored under its legacy name, once the member under its own name is gone.
// The write the list admits relies on the URL reaching a member the list
// decides alike for: the exact member x.txt removed after the header's last
// evaluation, revealing a legacy member x the requester may read and whose
// entity tag the list rules out, fails the write, which evaluates its If
// header again and answers 412 with nothing written. Where the requester may
// not read x either, the URL moved from one concealed member to another
// changes nothing they may observe, and the write commits without evaluating
// its header again.
func TestPostgres_WriteRelyingOnAConcealedMemberFailsOnceItsURLRevealsAnother(t *testing.T) {
	for _, domain := range []struct {
		name string
		// seed stores x and x.txt in a collection of owner's and returns
		// its path and the statement removing x.txt.
		seed func(t *testing.T, db *store.Store, owner *store.User) (string, string)
	}{
		{
			name: "calendar",
			seed: func(t *testing.T, db *store.Store, owner *store.User) (string, string) {
				cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: owner.ID, Name: "Theirs"})
				if err != nil {
					t.Fatal(err)
				}
				for _, name := range []string{"x", "x.txt"} {
					if _, err := db.Events.Upsert(t.Context(), store.Event{CalendarID: cal.ID, UID: name, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(name)), ETag: "etag-" + name}); err != nil {
						t.Fatal(err)
					}
				}
				return fmt.Sprintf("/dav/calendars/%d", cal.ID), fmt.Sprintf(`DELETE FROM events WHERE calendar_id = %d AND resource_name = 'x.txt'`, cal.ID)
			},
		},
		{
			name: "address book",
			seed: func(t *testing.T, db *store.Store, owner *store.User) (string, string) {
				book, err := db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: owner.ID, Name: "Theirs"})
				if err != nil {
					t.Fatal(err)
				}
				for _, name := range []string{"x", "x.txt"} {
					if _, err := db.Contacts.Upsert(t.Context(), store.Contact{AddressBookID: book.ID, UID: name, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+name, "FN:"+name), ETag: "etag-" + name}); err != nil {
						t.Fatal(err)
					}
				}
				return fmt.Sprintf("/dav/addressbooks/%d", book.ID), fmt.Sprintf(`DELETE FROM contacts WHERE address_book_id = %d AND resource_name = 'x.txt'`, book.ID)
			},
		},
	} {
		for _, mode := range []struct {
			name string
			// legacyReadable grants the requester read on x.
			legacyReadable bool
		}{
			{name: "legacy member readable", legacyReadable: true},
			{name: "legacy member concealed"},
		} {
			t.Run(domain.name+"/"+mode.name, func(t *testing.T) {
				// serve sends the PROPPATCH with x.txt removed right after
				// the read of its ACL numbered removeAt, none when 0, and
				// returns the answer, whether it stored X:note and how often
				// x.txt's ACL was read.
				serve := func(removeAt int) (*httptest.ResponseRecorder, bool, int) {
					ctx := context.Background()
					db := newDAVPostgresStore(t)
					owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
					if err != nil {
						t.Fatal(err)
					}
					requester, err := db.Users.UpsertOAuthUser(ctx, "requester", "requester@example.test", "", "")
					if err != nil {
						t.Fatal(err)
					}
					mine, err := db.Calendars.Create(ctx, store.Calendar{UserID: requester.ID, Name: "Mine"})
					if err != nil {
						t.Fatal(err)
					}
					if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: mine.ID, UID: "a", ResourceName: "a", RawICAL: buildCalendarObject(buildVEvent("a")), ETag: "etag-a"}); err != nil {
						t.Fatal(err)
					}
					collection, remove := domain.seed(t, db, owner)
					if mode.legacyReadable {
						if err := db.ACLEntries.SetACL(ctx, store.MemberStatePath(collection, "x"), []store.ACLEntry{{PrincipalHref: acl.PrincipalHref(requester.ID), IsGrant: true, Privilege: "read"}}); err != nil {
							t.Fatal(err)
						}
					}
					reads := 0
					db.ACLEntries = &aclPathReadMutation{ACLRepository: db.ACLEntries, path: store.MemberStatePath(collection, "x.txt"), mutate: func() error {
						reads++
						if reads != removeAt {
							return nil
						}
						return execRetrySQLErr(ctx, db, remove)
					}}
					h := NewDavServer(Options{Store: db})
					ifHeader := "<" + collection + `/x.txt> (Not ["etag-x"])`
					rr := serveRetryRequest(h, requester, "PROPPATCH", fmt.Sprintf("/dav/calendars/%d/a.ics", mine.ID), conditionalNoteProppatch, map[string]string{"If": ifHeader})
					props, err := db.DeadProperties.ListByResources(ctx, []string{fmt.Sprintf("/dav/calendars/%d/a", mine.ID)})
					if err != nil {
						t.Fatal(err)
					}
					return rr, len(props) != 0, reads
				}

				rr, written, reads := serve(0)
				if rr.Code != http.StatusMultiStatus || !written || reads == 0 {
					t.Fatalf("uncontended PROPPATCH = %d, written = %v after %d reads of x.txt's ACL; want 207 and written: %s", rr.Code, written, reads, rr.Body.String())
				}
				// The last read of x.txt's ACL a committing request makes is
				// its final evaluation of the If header.
				uncontended := reads
				rr, written, reads = serve(uncontended)
				if !mode.legacyReadable {
					if rr.Code != http.StatusMultiStatus || !written || reads != uncontended {
						t.Fatalf("PROPPATCH = %d, written = %v after %d reads of x.txt's ACL; want 207, written and %d reads: %s", rr.Code, written, reads, uncontended, rr.Body.String())
					}
					return
				}
				if rr.Code != http.StatusPreconditionFailed || written {
					t.Fatalf("PROPPATCH = %d, written = %v; want 412 and nothing written: %s", rr.Code, written, rr.Body.String())
				}
			})
		}
	}
}
