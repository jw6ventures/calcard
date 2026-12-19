package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// contactReadMutation is eventReadMutation for contacts: mutate runs after
// every read that finds a contact, with its body or without it, so the caller
// keeps the state it read while the store moves on.
type contactReadMutation struct {
	store.ContactRepository
	mutate func(*store.Contact) error
	calls  int
}

func (r *contactReadMutation) GetByResourceName(ctx context.Context, addressBookID int64, name string) (*store.Contact, error) {
	contact, err := r.ContactRepository.GetByResourceName(ctx, addressBookID, name)
	if err == nil && contact != nil {
		if err := r.found(contact); err != nil {
			return nil, err
		}
	}
	return contact, err
}

func (r *contactReadMutation) ListMetadataByResourceNames(ctx context.Context, addressBookID int64, names []string) ([]store.Contact, error) {
	contacts, err := r.ContactRepository.ListMetadataByResourceNames(ctx, addressBookID, names)
	for i := range contacts {
		if err == nil {
			err = r.found(&contacts[i])
		}
	}
	if err != nil {
		return nil, err
	}
	return contacts, nil
}

func (r *contactReadMutation) found(contact *store.Contact) error {
	r.calls++
	return r.mutate(contact)
}

// retryDomain is what a write-retry test needs of calendar or address book
// collections: how to make one bound to a URL segment, rebind that segment,
// store a member body, and change or find a member behind the handler's back.
type retryDomain struct {
	name        string
	prefix      string
	extension   string
	contentType string
	body        func(uid, text string) string
	// create makes a collection the user can reach at /prefix/<segment>, and
	// returns its ID.
	create func(t *testing.T, db *store.Store, user *store.User, segment string) int64
	// rebind gives segment to the collection to, taking it from the one from,
	// as a client renaming both would.
	rebind func(ctx context.Context, db *store.Store, from, to int64, segment string) error
	// member reports the ETag of the member holding uid in collection, or "".
	member func(t *testing.T, db *store.Store, collection int64, uid string) (etag string, lastModified time.Time)
	// table, collectionColumn and bodyColumn name the member rows for raw
	// updates.
	table, collectionColumn, bodyColumn string
	// onFirstRead runs change once, right after the handler's first read of a
	// member of collection that found one.
	onFirstRead func(db *store.Store, collection int64, change func() error)
}

func retryDomains() []retryDomain {
	return []retryDomain{
		{
			name:        "calendar",
			prefix:      "/dav/calendars/",
			extension:   ".ics",
			contentType: "text/calendar",
			body: func(uid, text string) string {
				return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Retry//EN\r\nBEGIN:VEVENT\r\nUID:" + uid +
					"\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nSUMMARY:" + text + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
			},
			create: func(t *testing.T, db *store.Store, user *store.User, segment string) int64 {
				t.Helper()
				slug := segment
				cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Calendar " + segment, Slug: &slug})
				if err != nil {
					t.Fatal(err)
				}
				return cal.ID
			},
			rebind: func(ctx context.Context, db *store.Store, from, to int64, segment string) error {
				if err := execRetrySQLErr(ctx, db, `UPDATE calendars SET slug = 'rebound-' || id WHERE id = $1`, from); err != nil {
					return err
				}
				return execRetrySQLErr(ctx, db, `UPDATE calendars SET slug = $2 WHERE id = $1`, to, segment)
			},
			member: func(t *testing.T, db *store.Store, collection int64, uid string) (string, time.Time) {
				t.Helper()
				event, err := db.Events.GetByUID(t.Context(), collection, uid)
				if err != nil {
					t.Fatal(err)
				}
				if event == nil {
					return "", time.Time{}
				}
				return event.ETag, event.LastModified
			},
			table: "events", collectionColumn: "calendar_id", bodyColumn: "raw_ical",
			onFirstRead: func(db *store.Store, collection int64, change func() error) {
				done := false
				db.Events = &eventReadMutation{EventRepository: db.Events, mutate: func(event *store.Event) error {
					if done || event.CalendarID != collection {
						return nil
					}
					done = true
					return change()
				}}
			},
		},
		{
			name:        "contact",
			prefix:      "/dav/addressbooks/",
			extension:   ".vcf",
			contentType: "text/vcard",
			body: func(uid, text string) string {
				return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + text + "\r\nN:" + text + ";;;;\r\nEND:VCARD\r\n"
			},
			create: func(t *testing.T, db *store.Store, user *store.User, segment string) int64 {
				t.Helper()
				book, err := db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: segment})
				if err != nil {
					t.Fatal(err)
				}
				return book.ID
			},
			rebind: func(ctx context.Context, db *store.Store, from, to int64, segment string) error {
				if err := execRetrySQLErr(ctx, db, `UPDATE address_books SET name = 'rebound-' || id WHERE id = $1`, from); err != nil {
					return err
				}
				return execRetrySQLErr(ctx, db, `UPDATE address_books SET name = $2 WHERE id = $1`, to, segment)
			},
			member: func(t *testing.T, db *store.Store, collection int64, uid string) (string, time.Time) {
				t.Helper()
				contact, err := db.Contacts.GetByUID(t.Context(), collection, uid)
				if err != nil {
					t.Fatal(err)
				}
				if contact == nil {
					return "", time.Time{}
				}
				return contact.ETag, contact.LastModified
			},
			table: "contacts", collectionColumn: "address_book_id", bodyColumn: "raw_vcard",
			onFirstRead: func(db *store.Store, collection int64, change func() error) {
				done := false
				db.Contacts = &contactReadMutation{ContactRepository: db.Contacts, mutate: func(contact *store.Contact) error {
					if done || contact.AddressBookID != collection {
						return nil
					}
					done = true
					return change()
				}}
			},
		},
	}
}

// execRetrySQLErr runs query in a transaction of its own, as a concurrent
// request's write would land.
func execRetrySQLErr(ctx context.Context, db *store.Store, query string, args ...any) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return err
	}
	return tx.Commit()
}

func serveRetryRequest(h *DavServer, user *store.User, method, target, body string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for name, value := range header {
		req.Header.Set(name, value)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	return rr
}

// A conditional PUT is decided on the state the handler read, and an update
// committed by another client after that read makes the condition false. RFC
// 9110 §13.1.4 and RFC 4918 §10.4 have such a PUT answer 412 rather than
// replace the update the client never saw, so the write must refuse to apply
// over any state other than the one its conditions were evaluated against.
func TestPostgres_ConditionalPutLosesToAConcurrentUpdate(t *testing.T) {
	for _, domain := range retryDomains() {
		for _, condition := range []string{"If-Unmodified-Since", "If"} {
			t.Run(domain.name+"/"+condition, func(t *testing.T) {
				db := newDAVPostgresStore(t)
				user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				collection := domain.create(t, db, user, "work")
				target := fmt.Sprintf("%s%d/x%s", domain.prefix, collection, domain.extension)
				h := NewDavServer(Options{Store: db})
				header := map[string]string{"Content-Type": domain.contentType}
				if rr := serveRetryRequest(h, user, http.MethodPut, target, domain.body("x", "Original"), header); rr.Code != http.StatusCreated {
					t.Fatalf("seed: %d %s", rr.Code, rr.Body.String())
				}
				etag, lastModified := domain.member(t, db, collection, "x")

				// The client was sent Last-Modified at one-second precision, so it
				// can only name the second the seed was stored in.
				switch condition {
				case "If-Unmodified-Since":
					header[condition] = lastModified.UTC().Format(http.TimeFormat)
				case "If":
					header[condition] = fmt.Sprintf(`(["%s"])`, etag)
				}
				concurrent := domain.body("x", "Concurrent")
				domain.onFirstRead(db, collection, func() error {
					// The store stamps last_modified from its own clock, so the
					// update has to land in a later second for the client's date
					// to stop holding.
					time.Sleep(time.Until(lastModified.Truncate(time.Second).Add(time.Second + 20*time.Millisecond)))
					return execRetrySQLErr(context.Background(), db,
						`UPDATE `+domain.table+` SET `+domain.bodyColumn+` = $3, etag = 'concurrent' WHERE `+domain.collectionColumn+` = $1 AND uid = $2`,
						collection, "x", concurrent)
				})
				h = NewDavServer(Options{Store: db})

				rr := serveRetryRequest(h, user, http.MethodPut, target, domain.body("x", "Mine"), header)
				if rr.Code != http.StatusPreconditionFailed {
					t.Fatalf("PUT over a concurrent update = %d, want 412: %s", rr.Code, rr.Body.String())
				}
				if stored, _ := domain.member(t, db, collection, "x"); stored != "concurrent" {
					t.Fatalf("stored ETag %q, want the concurrent update's", stored)
				}
			})
		}
	}
}

// A write retried after losing a race resolves its Request-URI again, and the
// collection segment may by then name another collection. The retry must not
// go on writing the collection it first resolved under the URL that now names
// the other one: that writes a resource the URL no longer identifies, checked
// against the other collection's ACL and locks.
func TestPostgres_RetriedWriteRefusesAReboundCollection(t *testing.T) {
	for _, domain := range retryDomains() {
		for _, method := range []string{http.MethodPut, "COPY", "MOVE"} {
			t.Run(domain.name+"/"+method, func(t *testing.T) {
				db := newDAVPostgresStore(t)
				user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				original := domain.create(t, db, user, "work")
				other := domain.create(t, db, user, "home")
				destination := domain.create(t, db, user, "elsewhere")
				h := NewDavServer(Options{Store: db})
				header := map[string]string{"Content-Type": domain.contentType}
				seed := func(collection int64, uid string) {
					target := fmt.Sprintf("%s%d/x%s", domain.prefix, collection, domain.extension)
					if rr := serveRetryRequest(h, user, http.MethodPut, target, domain.body(uid, "Seed"), header); rr.Code != http.StatusCreated {
						t.Fatalf("seed %s: %d %s", target, rr.Code, rr.Body.String())
					}
				}
				seed(original, "x")
				seed(other, "other")

				// The first attempt loses to a change of the member it read, and
				// meanwhile the URL's collection segment moves to the other
				// collection. A PUT's member is removed, which every PUT retries
				// on; a COPY or MOVE source is rewritten.
				domain.onFirstRead(db, original, func() error {
					change := `UPDATE ` + domain.table + ` SET etag = 'concurrent' WHERE ` + domain.collectionColumn + ` = $1 AND uid = $2`
					if method == http.MethodPut {
						change = `DELETE FROM ` + domain.table + ` WHERE ` + domain.collectionColumn + ` = $1 AND uid = $2`
					}
					if err := execRetrySQLErr(context.Background(), db, change, original, "x"); err != nil {
						return err
					}
					return domain.rebind(context.Background(), db, original, other, "work")
				})
				h = NewDavServer(Options{Store: db})

				target := domain.prefix + "work/x" + domain.extension
				body := ""
				if method == http.MethodPut {
					body = domain.body("x", "Mine")
				} else {
					header["Destination"] = fmt.Sprintf("%s%d/y%s", domain.prefix, destination, domain.extension)
				}
				rr := serveRetryRequest(h, user, method, target, body, header)
				if rr.Code != http.StatusConflict {
					t.Fatalf("%s retried across a rebinding = %d, want 409: %s", method, rr.Code, rr.Body.String())
				}
				switch method {
				case http.MethodPut:
					if etag, _ := domain.member(t, db, original, "x"); etag != "" {
						t.Fatalf("PUT recreated the member in the collection its URL no longer names")
					}
				default:
					if etag, _ := domain.member(t, db, destination, "x"); etag != "" {
						t.Fatalf("%s transferred a member of the collection its URL no longer names", method)
					}
					if etag, _ := domain.member(t, db, original, "x"); etag != "concurrent" {
						t.Fatalf("%s source in the original collection = %q, want it untouched", method, etag)
					}
				}
			})
		}
	}
}

// A PUT whose No-tag-list held against the member its Request-URI named holds
// only while the URL names it: a rename moving the URL's collection segment
// to another collection while the body uploads leaves the conditions about a
// member of that one. The write must not then replace the member of the
// collection first resolved; it is retried, finds the segment rebound, and is
// refused 409 as a retry is that finds its collection rebound.
func TestPostgres_ConditionalPutRefusesACollectionReboundDuringTheUpload(t *testing.T) {
	for _, domain := range retryDomains() {
		t.Run(domain.name, func(t *testing.T) {
			db := newDAVPostgresStore(t)
			user, err := db.Users.UpsertOAuthUser(t.Context(), "writer", "writer@example.test", "", "")
			if err != nil {
				t.Fatal(err)
			}
			original := domain.create(t, db, user, "work")
			other := domain.create(t, db, user, "home")
			h := NewDavServer(Options{Store: db})
			target := domain.prefix + "work/x" + domain.extension
			header := map[string]string{"Content-Type": domain.contentType}
			if rr := serveRetryRequest(h, user, http.MethodPut, target, domain.body("x", "Seed"), header); rr.Code != http.StatusCreated {
				t.Fatalf("seed: %d %s", rr.Code, rr.Body.String())
			}
			seeded, _ := domain.member(t, db, original, "x")

			h = NewDavServer(Options{Store: db})
			body := &uploadHookBody{Reader: strings.NewReader(domain.body("x", "Mine")), hook: func() {
				if err := domain.rebind(context.Background(), db, original, other, "work"); err != nil {
					t.Error(err)
				}
			}}
			req := httptest.NewRequest(http.MethodPut, target, body)
			req.Header.Set("Content-Type", domain.contentType)
			req.Header.Set("If", fmt.Sprintf(`(["%s"])`, seeded))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
			if rr.Code != http.StatusConflict {
				t.Fatalf("PUT across a rebinding = %d, want 409: %s", rr.Code, rr.Body.String())
			}
			if etag, _ := domain.member(t, db, original, "x"); etag != seeded {
				t.Fatalf("member of the collection the URL no longer names = %q, want it untouched (%q)", etag, seeded)
			}
			if etag, _ := domain.member(t, db, other, "x"); etag != "" {
				t.Fatalf("PUT created the member in the collection the URL now names")
			}
		})
	}
}
