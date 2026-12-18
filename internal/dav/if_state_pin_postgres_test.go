package dav

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// An If header list tagged with another resource can hold through that
// resource's entity tag (RFC 4918 §10.4.4), and the write it admits relies on
// that state as much as on a lock token the list names: a list matching the
// entity tag holds only while the resource keeps it, one ruling an entity tag
// out with Not only while the resource does not take it again, which
// restoring the octets the tag is a digest of does, and one ruling a lock
// token out only while no lock carrying it, such as one moved there, covers
// the resource. A change of the tagged resource committed after the header's
// last evaluation, and before the write commits, fails the write's own
// transaction; the write evaluates its If header again, which no longer
// holds, and answers 412 with nothing written. Left alone, the tagged state
// lets the write through.
func TestPostgres_WriteRelyingOnATaggedEntityTagFailsOnceItChanges(t *testing.T) {
	const original, rewritten = "original", "rewritten"
	const ruledOutToken = "opaquelocktoken:ruled-out"
	for _, tc := range []struct {
		name string
		// ifHeader is the header tagged with collection's b.ics, given the
		// entity tags b.ics had as first written and has now.
		ifHeader func(collection string, first, current *store.Event) string
		// change is the update of b.ics committed after the header's last
		// evaluation: after the last read of b.ics, or with afterLockRead
		// of its locks.
		change        func(ctx context.Context, db *store.Store, calendarID int64, first *store.Event) error
		afterLockRead bool
	}{
		{
			name: "entity tag matched",
			ifHeader: func(collection string, _, current *store.Event) string {
				return fmt.Sprintf(`<%sb.ics> (["%s"])`, collection, current.ETag)
			},
			change: func(ctx context.Context, db *store.Store, calendarID int64, _ *store.Event) error {
				return execRetrySQLErr(ctx, db, `UPDATE events SET etag = 'concurrent' WHERE calendar_id = $1 AND uid = 'b'`, calendarID)
			},
		},
		{
			name: "entity tag ruled out and then restored",
			ifHeader: func(collection string, first, _ *store.Event) string {
				return fmt.Sprintf(`<%sb.ics> (Not ["%s"])`, collection, first.ETag)
			},
			change: func(ctx context.Context, db *store.Store, calendarID int64, first *store.Event) error {
				return execRetrySQLErr(ctx, db, `UPDATE events SET raw_ical = $2, etag = $3 WHERE calendar_id = $1 AND uid = 'b'`, calendarID, first.RawICAL, first.ETag)
			},
		},
		{
			name: "lock token ruled out and then moved onto it",
			ifHeader: func(collection string, _, _ *store.Event) string {
				return fmt.Sprintf(`<%sb.ics> (Not <%s>)`, collection, ruledOutToken)
			},
			change: func(ctx context.Context, db *store.Store, calendarID int64, _ *store.Event) error {
				return execRetrySQLErr(ctx, db, `UPDATE locks SET resource_path = $1 WHERE token = $2`, fmt.Sprintf("/dav/calendars/%d/b", calendarID), ruledOutToken)
			},
			afterLockRead: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// serve sends the PROPPATCH with b.ics changed right after its
			// read numbered updateAt, none when 0, and returns the answer,
			// how many properties it stored and how often it read b.ics.
			serve := func(t *testing.T, updateAt int) (*httptest.ResponseRecorder, int, int) {
				db := newDAVPostgresStore(t)
				user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				slug := "work"
				cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Work", Slug: &slug})
				if err != nil {
					t.Fatal(err)
				}
				h := NewDavServer(Options{Store: db})
				collection := fmt.Sprintf("/dav/calendars/%d/", cal.ID)
				put := func(name, summary string) {
					body := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Pin//EN\r\nBEGIN:VEVENT\r\nUID:" + name +
						"\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:" + summary + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
					if rr := serveRetryRequest(h, user, http.MethodPut, collection+name+".ics", body, map[string]string{"Content-Type": "text/calendar"}); rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
						t.Fatalf("seed %s: %d %s", name, rr.Code, rr.Body.String())
					}
				}
				put("a", original)
				put("b", original)
				first, err := db.Events.GetByUID(t.Context(), cal.ID, "b")
				if err != nil {
					t.Fatal(err)
				}
				put("b", rewritten)
				current, err := db.Events.GetByUID(t.Context(), cal.ID, "b")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.Locks.Create(t.Context(), store.Lock{
					Token: ruledOutToken, ResourcePath: fmt.Sprintf("/dav/calendars/%d/c", cal.ID), UserID: user.ID,
					LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
				}); err != nil {
					t.Fatal(err)
				}
				reads := 0
				changeAfterRead := func() error {
					reads++
					if reads != updateAt {
						return nil
					}
					return tc.change(context.Background(), db, cal.ID, first)
				}
				if tc.afterLockRead {
					db.Locks = &lockReadMutation{LockRepository: db.Locks, path: fmt.Sprintf("/dav/calendars/%d/b", cal.ID), mutate: changeAfterRead}
				} else {
					db.Events = &eventReadMutation{EventRepository: db.Events, mutate: func(event *store.Event) error {
						if event.ResourceName != "b" {
							return nil
						}
						return changeAfterRead()
					}}
				}
				h = NewDavServer(Options{Store: db})

				rr := serveRetryRequest(h, user, "PROPPATCH", collection+"a.ics", conditionalNoteProppatch, map[string]string{"If": tc.ifHeader(collection, first, current)})
				props, err := db.DeadProperties.ListByResources(t.Context(), []string{fmt.Sprintf("/dav/calendars/%d/a", cal.ID)})
				if err != nil {
					t.Fatal(err)
				}
				return rr, len(props), reads
			}

			rr, stored, reads := serve(t, 0)
			if rr.Code != http.StatusMultiStatus || stored == 0 || reads == 0 {
				t.Fatalf("uncontended PROPPATCH = %d with %d properties stored after %d reads of the tagged resource; want 207 storing X:note: %s", rr.Code, stored, reads, rr.Body.String())
			}
			// The last read of the tagged resource a committing request makes
			// is its final evaluation of the If header.
			rr, stored, _ = serve(t, reads)
			if rr.Code != http.StatusPreconditionFailed || stored != 0 {
				t.Fatalf("PROPPATCH = %d with %d properties stored; want 412 and nothing stored: %s", rr.Code, stored, rr.Body.String())
			}
		})
	}
}

// lockReadMutation runs mutate after each read of the locks on path.
type lockReadMutation struct {
	store.LockRepository
	path   string
	mutate func() error
}

func (r *lockReadMutation) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	locks, err := r.LockRepository.ListByResources(ctx, paths)
	if err == nil && slices.Contains(paths, r.path) {
		err = r.mutate()
	}
	return locks, err
}

// A list tagged with a resource the requester may not read matches only the
// requester's own lock tokens there (RFC 3744 §3.1), so a token it rules out
// with Not holds only while none of the requester's own locks carrying it
// covers the resource: their lock moved onto it after the header's last
// evaluation fails the write, which answers 412 once its header is evaluated
// again. Another principal's lock moved there changes nothing the requester
// may observe, and the write commits.
func TestPostgres_WriteRulingOutALockTokenOnAnUnreadableResource(t *testing.T) {
	const ruledOutToken = "opaquelocktoken:ruled-out"
	// serve sends the stranger's PROPPATCH of their own a.ics with the lock,
	// the stranger's own when ownLock and otherwise the owner's, moved onto
	// the owner's b.ics right after the read of b's locks numbered updateAt,
	// none when 0, and returns the answer, how many properties it stored and
	// how often it read b's locks.
	serve := func(t *testing.T, ownLock bool, updateAt int) (*httptest.ResponseRecorder, int, int) {
		db := newDAVPostgresStore(t)
		owner, err := db.Users.UpsertOAuthUser(t.Context(), "owner", "owner@example.test", "", "")
		if err != nil {
			t.Fatal(err)
		}
		stranger, err := db.Users.UpsertOAuthUser(t.Context(), "stranger", "stranger@example.test", "", "")
		if err != nil {
			t.Fatal(err)
		}
		work, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: owner.ID, Name: "Work"})
		if err != nil {
			t.Fatal(err)
		}
		mine, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: stranger.ID, Name: "Mine"})
		if err != nil {
			t.Fatal(err)
		}
		h := NewDavServer(Options{Store: db})
		put := func(user *store.User, collection, name string) {
			body := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Pin//EN\r\nBEGIN:VEVENT\r\nUID:" + name +
				"\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:" + name + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
			if rr := serveRetryRequest(h, user, http.MethodPut, collection+name+".ics", body, map[string]string{"Content-Type": "text/calendar"}); rr.Code != http.StatusCreated {
				t.Fatalf("seed %s: %d %s", name, rr.Code, rr.Body.String())
			}
		}
		workPath, minePath := fmt.Sprintf("/dav/calendars/%d/", work.ID), fmt.Sprintf("/dav/calendars/%d/", mine.ID)
		put(owner, workPath, "b")
		put(stranger, minePath, "a")
		lock := store.Lock{
			Token: ruledOutToken, ResourcePath: fmt.Sprintf("/dav/calendars/%d/c", work.ID), UserID: owner.ID,
			LockScope: "exclusive", LockType: "write", Depth: "0", TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
		}
		if ownLock {
			lock.ResourcePath, lock.UserID = fmt.Sprintf("/dav/calendars/%d/c", mine.ID), stranger.ID
		}
		if _, err := db.Locks.Create(t.Context(), lock); err != nil {
			t.Fatal(err)
		}
		tagged := fmt.Sprintf("/dav/calendars/%d/b", work.ID)
		reads := 0
		db.Locks = &lockReadMutation{LockRepository: db.Locks, path: tagged, mutate: func() error {
			reads++
			if reads != updateAt {
				return nil
			}
			return execRetrySQLErr(context.Background(), db, `UPDATE locks SET resource_path = $1 WHERE token = $2`, tagged, ruledOutToken)
		}}
		h = NewDavServer(Options{Store: db})

		ifHeader := fmt.Sprintf(`<%sb.ics> (Not <%s>)`, workPath, ruledOutToken)
		rr := serveRetryRequest(h, stranger, "PROPPATCH", minePath+"a.ics", conditionalNoteProppatch, map[string]string{"If": ifHeader})
		props, err := db.DeadProperties.ListByResources(t.Context(), []string{fmt.Sprintf("/dav/calendars/%d/a", mine.ID)})
		if err != nil {
			t.Fatal(err)
		}
		return rr, len(props), reads
	}

	for _, tc := range []struct {
		name    string
		ownLock bool
		want    int
	}{
		{name: "the requester's own lock", ownLock: true, want: http.StatusPreconditionFailed},
		{name: "another principal's lock", want: http.StatusMultiStatus},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr, stored, reads := serve(t, tc.ownLock, 0)
			if rr.Code != http.StatusMultiStatus || stored == 0 || reads == 0 {
				t.Fatalf("uncontended PROPPATCH = %d with %d properties stored after %d reads of the tagged resource's locks; want 207 storing X:note: %s", rr.Code, stored, reads, rr.Body.String())
			}
			rr, stored, _ = serve(t, tc.ownLock, reads)
			if rr.Code != tc.want || (stored == 0) != (tc.want == http.StatusPreconditionFailed) {
				t.Fatalf("PROPPATCH = %d with %d properties stored; want %d: %s", rr.Code, stored, tc.want, rr.Body.String())
			}
		})
	}
}

// birthdaySourceReadMutation runs mutate after each read of the state the
// birthday calendar is generated from: the requester's address books, and the
// contacts carrying a birthday.
type birthdaySourceReadMutation struct {
	mutate func() error
}

type birthdayBookReads struct {
	store.AddressBookRepository
	*birthdaySourceReadMutation
}

func (r birthdayBookReads) ListByUser(ctx context.Context, userID int64) ([]store.AddressBook, error) {
	books, err := r.AddressBookRepository.ListByUser(ctx, userID)
	if err == nil {
		err = r.mutate()
	}
	return books, err
}

type birthdayContactReads struct {
	store.ContactRepository
	*birthdaySourceReadMutation
}

func (r birthdayContactReads) ListWithBirthdaysByUserLimit(ctx context.Context, userID int64, limit int) ([]store.Contact, error) {
	contacts, err := r.ContactRepository.ListWithBirthdaysByUserLimit(ctx, userID, limit)
	if err == nil {
		err = r.mutate()
	}
	return contacts, err
}

// The birthday calendar's entity tags and sync token are generated from the
// requester's address books and contacts rather than stored, and an If header
// list tagged with one of its resources holds through them as through any
// other's. A change of the contact the calendar is generated from, committed
// after the header's last evaluation and before the write it admits commits,
// fails the write; the write evaluates its If header again, which no longer
// holds, and answers 412 with nothing written.
func TestPostgres_WriteRelyingOnAGeneratedBirthdayStateFailsOnceItChanges(t *testing.T) {
	// serve sends the PROPPATCH with the contact renamed right after the read
	// of the birthday calendar's source numbered updateAt, none when 0, and
	// returns the answer, how many properties it stored and how often it read
	// the source.
	serve := func(t *testing.T, tagged func(birthdayHref, etag, syncToken string) string, updateAt int) (*httptest.ResponseRecorder, int, int) {
		db := newDAVPostgresStore(t)
		user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
		if err != nil {
			t.Fatal(err)
		}
		slug := "work"
		cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Work", Slug: &slug})
		if err != nil {
			t.Fatal(err)
		}
		book, err := db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "People"})
		if err != nil {
			t.Fatal(err)
		}
		h := NewDavServer(Options{Store: db})
		collection := fmt.Sprintf("/dav/calendars/%d/", cal.ID)
		event := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Pin//EN\r\nBEGIN:VEVENT\r\nUID:a\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:a\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
		if rr := serveRetryRequest(h, user, http.MethodPut, collection+"a.ics", event, map[string]string{"Content-Type": "text/calendar"}); rr.Code != http.StatusCreated {
			t.Fatalf("seed event: %d %s", rr.Code, rr.Body.String())
		}
		card := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nN:Alice;;;;\r\nBDAY:1990-05-17\r\nEND:VCARD\r\n"
		if rr := serveRetryRequest(h, user, http.MethodPut, fmt.Sprintf("/dav/addressbooks/%d/alice.vcf", book.ID), card, map[string]string{"Content-Type": "text/vcard"}); rr.Code != http.StatusCreated {
			t.Fatalf("seed contact: %d %s", rr.Code, rr.Body.String())
		}
		generated, err := h.birthdayEvent(t.Context(), user, birthdayEventUID(book.ID, "alice"))
		if err != nil || generated == nil {
			t.Fatalf("birthday event = %v, %v", generated, err)
		}
		state, err := h.readBirthdayCollectionState(t.Context(), user.ID)
		if err != nil {
			t.Fatal(err)
		}

		reads := 0
		source := &birthdaySourceReadMutation{mutate: func() error {
			reads++
			if reads != updateAt {
				return nil
			}
			return execRetrySQLErr(context.Background(), db, `UPDATE contacts SET display_name = 'Alicia' WHERE address_book_id = $1 AND uid = 'alice'`, book.ID)
		}}
		db.AddressBooks = birthdayBookReads{AddressBookRepository: db.AddressBooks, birthdaySourceReadMutation: source}
		db.Contacts = birthdayContactReads{ContactRepository: db.Contacts, birthdaySourceReadMutation: source}
		h = NewDavServer(Options{Store: db})

		birthdayHref := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(book.ID, "alice"))
		rr := serveRetryRequest(h, user, "PROPPATCH", collection+"a.ics", conditionalNoteProppatch, map[string]string{"If": tagged(birthdayHref, generated.ETag, state.syncToken())})
		props, err := db.DeadProperties.ListByResources(t.Context(), []string{fmt.Sprintf("/dav/calendars/%d/a", cal.ID)})
		if err != nil {
			t.Fatal(err)
		}
		return rr, len(props), reads
	}

	for _, tc := range []struct {
		name   string
		tagged func(birthdayHref, etag, syncToken string) string
	}{
		{name: "generated entity tag", tagged: func(birthdayHref, etag, _ string) string {
			return fmt.Sprintf(`<%s> (["%s"])`, birthdayHref, etag)
		}},
		{name: "generated sync token", tagged: func(_, _, syncToken string) string {
			return fmt.Sprintf(`<%s> (<%s>)`, birthdayCalendarHref(), syncToken)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr, stored, reads := serve(t, tc.tagged, 0)
			if rr.Code != http.StatusMultiStatus || stored == 0 || reads == 0 {
				t.Fatalf("uncontended PROPPATCH = %d with %d properties stored after %d reads of the birthday source; want 207 storing X:note: %s", rr.Code, stored, reads, rr.Body.String())
			}
			// The last read of the source a committing request makes is its
			// final evaluation of the If header.
			rr, stored, _ = serve(t, tc.tagged, reads)
			if rr.Code != http.StatusPreconditionFailed || stored != 0 {
				t.Fatalf("PROPPATCH = %d with %d properties stored; want 412 and nothing stored: %s", rr.Code, stored, rr.Body.String())
			}
		})
	}
}

// calendarReadMutation runs mutate after each read of calendars, by ID or as
// the requester's accessible list.
type calendarReadMutation struct {
	store.CalendarRepository
	mutate func() error
}

func (r *calendarReadMutation) GetByID(ctx context.Context, id int64) (*store.Calendar, error) {
	cal, err := r.CalendarRepository.GetByID(ctx, id)
	if err == nil {
		err = r.mutate()
	}
	return cal, err
}

func (r *calendarReadMutation) ListAccessible(ctx context.Context, userID int64) ([]store.CalendarAccess, error) {
	calendars, err := r.CalendarRepository.ListAccessible(ctx, userID)
	if err == nil {
		err = r.mutate()
	}
	return calendars, err
}

// An If header list tagged with a URL holds through the resource that URL
// named when the list was evaluated (RFC 4918 §10.4.4), and the write it
// admits relies on the URL still naming it: a member created under the exact
// name a URL spells takes the URL from a member it reached by its legacy
// name, and a calendar slug or address book name moved elsewhere takes a URL
// from the collection it named, without changing that resource's own state.
// Such a rebinding committed after the header's last evaluation, and before
// the write commits, fails the write; the header evaluated again against what
// the URL now names no longer holds, and the write answers 412 with nothing
// written. Left alone, the binding lets the write through.
func TestPostgres_WriteRelyingOnATaggedURLFailsOnceItNamesAnotherResource(t *testing.T) {
	type seeded struct {
		db                    *store.Store
		user                  *store.User
		work, home            *store.Calendar
		book                  *store.AddressBook
		events                store.EventRepository
		contacts              store.ContactRepository
		calendarObject, vcard func(uid string) string
	}
	for _, tc := range []struct {
		name string
		// workSlug is the slug of the calendar named Work.
		workSlug string
		// prepare returns the If header, installs on s.db a hook that calls
		// read after each read of the tagged resource, and returns the
		// change that rebinds the tagged URL.
		prepare func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error)
	}{
		{
			name: "calendar member reached by its legacy name",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				legacy, err := s.events.Upsert(t.Context(), store.Event{CalendarID: s.work.ID, UID: "x", ResourceName: "x", RawICAL: s.calendarObject("x"), ETag: "etag-x"})
				if err != nil {
					t.Fatal(err)
				}
				s.db.Events = &eventReadMutation{EventRepository: s.events, mutate: func(event *store.Event) error {
					if event.ResourceName != "x" {
						return nil
					}
					return read()
				}}
				return fmt.Sprintf(`</dav/calendars/%d/x.txt> (["%s"])`, s.work.ID, legacy.ETag), func(ctx context.Context) error {
					_, err := s.events.Upsert(ctx, store.Event{CalendarID: s.work.ID, UID: "exact", ResourceName: "x.txt", RawICAL: s.calendarObject("exact"), ETag: "etag-exact"})
					return err
				}
			},
		},
		{
			name: "address book member reached by its legacy name",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				legacy, err := s.contacts.Upsert(t.Context(), store.Contact{AddressBookID: s.book.ID, UID: "x", ResourceName: "x", RawVCard: s.vcard("x"), ETag: "etag-x"})
				if err != nil {
					t.Fatal(err)
				}
				s.db.Contacts = &contactReadMutation{ContactRepository: s.contacts, mutate: func(contact *store.Contact) error {
					if contact.ResourceName != "x" {
						return nil
					}
					return read()
				}}
				return fmt.Sprintf(`</dav/addressbooks/%d/x.txt> (["%s"])`, s.book.ID, legacy.ETag), func(ctx context.Context) error {
					_, err := s.contacts.Upsert(ctx, store.Contact{AddressBookID: s.book.ID, UID: "exact", ResourceName: "x.txt", RawVCard: s.vcard("exact"), ETag: "etag-exact"})
					return err
				}
			},
		},
		{
			name:     "calendar slug moved from a tagged member's calendar",
			workSlug: "work",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				b, err := s.events.Upsert(t.Context(), store.Event{CalendarID: s.work.ID, UID: "b", ResourceName: "b", RawICAL: s.calendarObject("b"), ETag: "etag-b"})
				if err != nil {
					t.Fatal(err)
				}
				s.db.Events = &eventReadMutation{EventRepository: s.events, mutate: func(event *store.Event) error {
					if event.ResourceName != "b" {
						return nil
					}
					return read()
				}}
				return fmt.Sprintf(`</dav/calendars/work/b.ics> (["%s"])`, b.ETag), func(ctx context.Context) error {
					return execRetrySQLErr(ctx, s.db, `UPDATE calendars SET slug = 'moved' WHERE id = $1`, s.work.ID)
				}
			},
		},
		{
			name: "address book name moved from a tagged member's book",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				b, err := s.contacts.Upsert(t.Context(), store.Contact{AddressBookID: s.book.ID, UID: "b", ResourceName: "b", RawVCard: s.vcard("b"), ETag: "etag-b"})
				if err != nil {
					t.Fatal(err)
				}
				s.db.Contacts = &contactReadMutation{ContactRepository: s.contacts, mutate: func(contact *store.Contact) error {
					if contact.ResourceName != "b" {
						return nil
					}
					return read()
				}}
				return fmt.Sprintf(`</dav/addressbooks/People/b.vcf> (["%s"])`, b.ETag), func(ctx context.Context) error {
					return execRetrySQLErr(ctx, s.db, `UPDATE address_books SET name = 'Moved' WHERE id = $1`, s.book.ID)
				}
			},
		},
		{
			name: "calendar display name outranked by another calendar's slug",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				cal, err := s.db.Calendars.GetByID(t.Context(), s.work.ID)
				if err != nil {
					t.Fatal(err)
				}
				s.db.Calendars = &calendarReadMutation{CalendarRepository: s.db.Calendars, mutate: read}
				token := buildSyncToken(syncKindCalendar, cal.ID, cal.UpdatedAt)
				return fmt.Sprintf(`</dav/calendars/Work/> (<%s>)`, token), func(ctx context.Context) error {
					return execRetrySQLErr(ctx, s.db, `UPDATE calendars SET slug = 'work' WHERE id = $1`, s.home.ID)
				}
			},
		},
		{
			name: "member tag whose collection segment names no calendar yet",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				b, err := s.events.Upsert(t.Context(), store.Event{CalendarID: s.work.ID, UID: "b", ResourceName: "b", RawICAL: s.calendarObject("b"), ETag: "etag-b"})
				if err != nil {
					t.Fatal(err)
				}
				s.db.Calendars = &calendarReadMutation{CalendarRepository: s.db.Calendars, mutate: read}
				return fmt.Sprintf(`</dav/calendars/Elsewhere/b.ics> (Not ["%s"])`, b.ETag), func(ctx context.Context) error {
					return execRetrySQLErr(ctx, s.db, `UPDATE calendars SET name = 'Elsewhere' WHERE id = $1`, s.work.ID)
				}
			},
		},
		{
			name: "collection tag whose segment names two calendars",
			prepare: func(t *testing.T, s *seeded, read func() error) (string, func(context.Context) error) {
				twin, err := s.db.Calendars.Create(t.Context(), store.Calendar{UserID: s.user.ID, Name: "Work"})
				if err != nil {
					t.Fatal(err)
				}
				cal, err := s.db.Calendars.GetByID(t.Context(), s.work.ID)
				if err != nil {
					t.Fatal(err)
				}
				s.db.Calendars = &calendarReadMutation{CalendarRepository: s.db.Calendars, mutate: read}
				token := buildSyncToken(syncKindCalendar, cal.ID, cal.UpdatedAt)
				return fmt.Sprintf(`</dav/calendars/Work/> (Not <%s>)`, token), func(ctx context.Context) error {
					return execRetrySQLErr(ctx, s.db, `DELETE FROM calendars WHERE id = $1`, twin.ID)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The serves seed a writer of their own each in one schema; a
			// schema per serve made this test among the slowest of the
			// package against a disk-backed PostgreSQL.
			shared := newDAVPostgresStore(t)
			writers := 0
			// serve sends the PROPPATCH of home's a.ics with the tagged URL
			// rebound right after the read of the tagged resource numbered
			// updateAt, none when 0, and returns the answer, how many
			// properties it stored and how often it read the tagged resource.
			serve := func(t *testing.T, updateAt int) (*httptest.ResponseRecorder, int, int) {
				// A copy of the shared store, so the hooks prepare installs
				// on it read no other serve's resources.
				copied := *shared
				db := &copied
				writers++
				writer := fmt.Sprintf("writer-%d", writers)
				user, err := db.Users.UpsertOAuthUser(t.Context(), writer, writer+"@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				s := &seeded{db: db, user: user, events: db.Events, contacts: db.Contacts,
					calendarObject: func(uid string) string {
						return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Pin//EN\r\nBEGIN:VEVENT\r\nUID:" + uid +
							"\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:" + uid + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
					},
					vcard: func(uid string) string {
						return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + uid + "\r\nN:" + uid + ";;;;\r\nEND:VCARD\r\n"
					},
				}
				workSlug, homeSlug := cmp.Or(tc.workSlug, "w1"), "home"
				if s.work, err = db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Work", Slug: &workSlug}); err != nil {
					t.Fatal(err)
				}
				if s.home, err = db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Home", Slug: &homeSlug}); err != nil {
					t.Fatal(err)
				}
				if s.book, err = db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "People"}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Events.Upsert(t.Context(), store.Event{CalendarID: s.home.ID, UID: "a", ResourceName: "a", RawICAL: s.calendarObject("a"), ETag: "etag-a"}); err != nil {
					t.Fatal(err)
				}
				reads := 0
				var change func(context.Context) error
				ifHeader, change := tc.prepare(t, s, func() error {
					reads++
					if reads != updateAt {
						return nil
					}
					return change(context.Background())
				})
				h := NewDavServer(Options{Store: db})
				rr := serveRetryRequest(h, user, "PROPPATCH", fmt.Sprintf("/dav/calendars/%d/a.ics", s.home.ID), conditionalNoteProppatch, map[string]string{"If": ifHeader})
				props, err := db.DeadProperties.ListByResources(t.Context(), []string{fmt.Sprintf("/dav/calendars/%d/a", s.home.ID)})
				if err != nil {
					t.Fatal(err)
				}
				return rr, len(props), reads
			}

			rr, stored, reads := serve(t, 0)
			if rr.Code != http.StatusMultiStatus || stored == 0 || reads == 0 {
				t.Fatalf("uncontended PROPPATCH = %d with %d properties stored after %d reads of the tagged resource; want 207 storing X:note: %s", rr.Code, stored, reads, rr.Body.String())
			}
			rr, stored, _ = serve(t, reads)
			if rr.Code != http.StatusPreconditionFailed || stored != 0 {
				t.Fatalf("PROPPATCH = %d with %d properties stored; want 412 and nothing stored: %s", rr.Code, stored, rr.Body.String())
			}
		})
	}
}

// An If header naming many members of the birthday calendar reads the state
// they are generated from once per evaluation, however many it names: the
// address books and contacts are read as often for sixty tagged members as
// for one.
func TestPostgres_IfHeaderReadsTheBirthdaySourceOnceWhateverItsTags(t *testing.T) {
	db := newDAVPostgresStore(t)
	user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Work"})
	if err != nil {
		t.Fatal(err)
	}
	book, err := db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "People"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: db})
	collection := fmt.Sprintf("/dav/calendars/%d/", cal.ID)
	event := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Pin//EN\r\nBEGIN:VEVENT\r\nUID:a\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:a\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	if rr := serveRetryRequest(h, user, http.MethodPut, collection+"a.ics", event, map[string]string{"Content-Type": "text/calendar"}); rr.Code != http.StatusCreated {
		t.Fatalf("seed event: %d %s", rr.Code, rr.Body.String())
	}
	card := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nN:Alice;;;;\r\nBDAY:1990-05-17\r\nEND:VCARD\r\n"
	if rr := serveRetryRequest(h, user, http.MethodPut, fmt.Sprintf("/dav/addressbooks/%d/alice.vcf", book.ID), card, map[string]string{"Content-Type": "text/vcard"}); rr.Code != http.StatusCreated {
		t.Fatalf("seed contact: %d %s", rr.Code, rr.Body.String())
	}
	generated, err := h.birthdayEvent(t.Context(), user, birthdayEventUID(book.ID, "alice"))
	if err != nil || generated == nil {
		t.Fatalf("birthday event = %v, %v", generated, err)
	}
	books, contacts := db.AddressBooks, db.Contacts

	reads := func(tags int) int {
		count := 0
		source := &birthdaySourceReadMutation{mutate: func() error { count++; return nil }}
		db.AddressBooks = birthdayBookReads{AddressBookRepository: books, birthdaySourceReadMutation: source}
		db.Contacts = birthdayContactReads{ContactRepository: contacts, birthdaySourceReadMutation: source}
		h := NewDavServer(Options{Store: db})
		var ifHeader strings.Builder
		for i := range tags {
			fmt.Fprintf(&ifHeader, `<%s> (["missing"]) `, calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(book.ID, fmt.Sprintf("nobody-%d", i))))
		}
		fmt.Fprintf(&ifHeader, `<%s> (["%s"])`, calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(book.ID, "alice")), generated.ETag)
		rr := serveRetryRequest(h, user, "PROPPATCH", collection+"a.ics", conditionalNoteProppatch, map[string]string{"If": ifHeader.String()})
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("PROPPATCH with %d tagged birthday members = %d: %s", tags, rr.Code, rr.Body.String())
		}
		return count
	}
	if one, sixty := reads(1), reads(60); sixty != one {
		t.Fatalf("birthday source read %d times for 1 tagged member and %d for 60; want as many", one, sixty)
	}
}

// A No-tag-list is evaluated against the resource the Request-URI names
// (RFC 4918 §10.4.2), and a write it admits relies on the URL still naming
// that member as much as a tagged list does: a PUT through a URL that reaches
// the legacy member x matches x's entity tag, and a member created under the
// URL's own name after the handler's last read of x takes the URL from it. The
// write fails; decided again against the member the URL now names, whose
// entity tag the list does not name, it answers 412 and neither member
// changes. Left alone, the binding lets the PUT through to x.
func TestPostgres_UntaggedEntityTagFailsOnceTheRequestURINamesAnotherMember(t *testing.T) {
	calendarObject := func(uid, summary string) string {
		return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Pin//EN\r\nBEGIN:VEVENT\r\nUID:" + uid +
			"\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:" + summary + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	}
	vcard := func(uid, name string) string {
		return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + name + "\r\nN:" + name + ";;;;\r\nEND:VCARD\r\n"
	}
	// member is the legacy member x a test seeds, reached through target.
	type member struct {
		target, contentType, body string
		// create stores x.txt, and etags reads the entity tags of x and
		// x.txt, "" for one not stored.
		create func(context.Context) error
		etags  func() (string, string)
	}
	for _, tc := range []struct {
		name string
		// seed stores x and has read called after each read of it.
		seed func(t *testing.T, db *store.Store, user *store.User, read func() error) member
	}{
		{
			name: "calendar",
			seed: func(t *testing.T, db *store.Store, user *store.User, read func() error) member {
				cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Work"})
				if err != nil {
					t.Fatal(err)
				}
				events := db.Events
				if _, err := events.Upsert(t.Context(), store.Event{CalendarID: cal.ID, UID: "x", ResourceName: "x", RawICAL: calendarObject("x", "x"), ETag: "etag-x"}); err != nil {
					t.Fatal(err)
				}
				db.Events = &eventReadMutation{EventRepository: events, mutate: func(event *store.Event) error {
					if event.ResourceName != "x" {
						return nil
					}
					return read()
				}}
				etag := func(name string) string {
					event, err := events.GetByResourceName(t.Context(), cal.ID, name)
					if err != nil {
						t.Fatal(err)
					}
					if event == nil {
						return ""
					}
					return event.ETag
				}
				return member{
					target: fmt.Sprintf("/dav/calendars/%d/x.txt", cal.ID), contentType: "text/calendar", body: calendarObject("x", "rewritten"),
					create: func(ctx context.Context) error {
						_, err := events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "exact", ResourceName: "x.txt", RawICAL: calendarObject("exact", "exact"), ETag: "etag-exact"})
						return err
					},
					etags: func() (string, string) { return etag("x"), etag("x.txt") },
				}
			},
		},
		{
			name: "address book",
			seed: func(t *testing.T, db *store.Store, user *store.User, read func() error) member {
				book, err := db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "People"})
				if err != nil {
					t.Fatal(err)
				}
				contacts := db.Contacts
				if _, err := contacts.Upsert(t.Context(), store.Contact{AddressBookID: book.ID, UID: "x", ResourceName: "x", RawVCard: vcard("x", "x"), ETag: "etag-x"}); err != nil {
					t.Fatal(err)
				}
				db.Contacts = &contactReadMutation{ContactRepository: contacts, mutate: func(contact *store.Contact) error {
					if contact.ResourceName != "x" {
						return nil
					}
					return read()
				}}
				etag := func(name string) string {
					contact, err := contacts.GetByResourceName(t.Context(), book.ID, name)
					if err != nil {
						t.Fatal(err)
					}
					if contact == nil {
						return ""
					}
					return contact.ETag
				}
				return member{
					target: fmt.Sprintf("/dav/addressbooks/%d/x.txt", book.ID), contentType: "text/vcard", body: vcard("x", "rewritten"),
					create: func(ctx context.Context) error {
						_, err := contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "exact", ResourceName: "x.txt", RawVCard: vcard("exact", "exact"), ETag: "etag-exact"})
						return err
					},
					etags: func() (string, string) { return etag("x"), etag("x.txt") },
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// serve sends the PUT with x.txt created right after the read of
			// x numbered createAt, none when 0, and returns the answer, the
			// entity tags of x and x.txt and how often x was read.
			serve := func(t *testing.T, createAt int) (*httptest.ResponseRecorder, string, string, int) {
				db := newDAVPostgresStore(t)
				user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				reads := 0
				var x member
				x = tc.seed(t, db, user, func() error {
					reads++
					if reads != createAt {
						return nil
					}
					return x.create(context.Background())
				})
				h := NewDavServer(Options{Store: db})
				rr := serveRetryRequest(h, user, http.MethodPut, x.target, x.body, map[string]string{"Content-Type": x.contentType, "If": `(["etag-x"])`})
				legacy, exact := x.etags()
				return rr, legacy, exact, reads
			}

			rr, legacy, exact, reads := serve(t, 0)
			if rr.Code != http.StatusNoContent || legacy == "etag-x" || exact != "" || reads == 0 {
				t.Fatalf("uncontended PUT = %d, x = %q, x.txt = %q after %d reads of x; want 204 rewriting x: %s", rr.Code, legacy, exact, reads, rr.Body.String())
			}
			// The last read of x a committing PUT makes is the one its
			// If header was evaluated against.
			rr, legacy, exact, _ = serve(t, reads)
			if rr.Code != http.StatusPreconditionFailed || legacy != "etag-x" || exact != "etag-exact" {
				t.Fatalf("PUT = %d, x = %q, x.txt = %q; want 412 with x and x.txt as stored: %s", rr.Code, legacy, exact, rr.Body.String())
			}
		})
	}
}
