package dav

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/lib/pq"
)

// bodyReadingEvents records every read through the event repository that
// returns events with their bodies.
type bodyReadingEvents struct {
	store.EventRepository
	bodyReads []string
}

func (r *bodyReadingEvents) GetByResourceName(ctx context.Context, calendarID int64, name string) (*store.Event, error) {
	r.bodyReads = append(r.bodyReads, "GetByResourceName")
	return r.EventRepository.GetByResourceName(ctx, calendarID, name)
}

func (r *bodyReadingEvents) GetByUID(ctx context.Context, calendarID int64, uid string) (*store.Event, error) {
	r.bodyReads = append(r.bodyReads, "GetByUID")
	return r.EventRepository.GetByUID(ctx, calendarID, uid)
}

func (r *bodyReadingEvents) ReadBodies(ctx context.Context, calendarID int64, ids []int64, maxBytes int) (store.MemberBodies[store.Event], error) {
	r.bodyReads = append(r.bodyReads, "ReadBodies")
	return r.EventRepository.ReadBodies(ctx, calendarID, ids, maxBytes)
}

// bodyReadingContacts is bodyReadingEvents for contacts.
type bodyReadingContacts struct {
	store.ContactRepository
	bodyReads []string
}

func (r *bodyReadingContacts) GetByResourceName(ctx context.Context, addressBookID int64, name string) (*store.Contact, error) {
	r.bodyReads = append(r.bodyReads, "GetByResourceName")
	return r.ContactRepository.GetByResourceName(ctx, addressBookID, name)
}

func (r *bodyReadingContacts) GetByUID(ctx context.Context, addressBookID int64, uid string) (*store.Contact, error) {
	r.bodyReads = append(r.bodyReads, "GetByUID")
	return r.ContactRepository.GetByUID(ctx, addressBookID, uid)
}

func (r *bodyReadingContacts) ReadBodies(ctx context.Context, addressBookID int64, ids []int64, maxBytes int) (store.MemberBodies[store.Contact], error) {
	r.bodyReads = append(r.bodyReads, "ReadBodies")
	return r.ContactRepository.ReadBodies(ctx, addressBookID, ids, maxBytes)
}

// newDAVPostgresStoreCountingRowBytes is newDAVPostgresStore counting the
// octets of every value PostgreSQL returns.
func newDAVPostgresStoreCountingRowBytes(t *testing.T) (*store.Store, *rowBytesCounter) {
	t.Helper()
	counter := &rowBytesCounter{}
	db := openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
		connector, err := pq.NewConnector(dsn)
		if err != nil {
			return nil, err
		}
		return sql.OpenDB(rowBytesConnector{base: connector, counter: counter}), nil
	})
	return db, counter
}

// largeMemberBody is the size of the members whose bodies the tests below
// must not read, and unreadBodyBudget what a request that reads none of them
// may still be returned: identities, validators, ACL entries, locks.
const (
	largeMemberBody  = 256 << 10
	unreadBodyBudget = 16 << 10
)

// The owner's DELETE of a member decides on the member's identity and
// validators alone, so neither the handler nor the store's locked check reads
// the body: nothing near its size comes back from PostgreSQL, and no read
// through the repository carries a body.
func TestPostgres_OwnerMemberDeleteReadsNoBody(t *testing.T) {
	for _, domain := range []string{"calendar", "address book"} {
		t.Run(domain, func(t *testing.T) {
			db, rowBytes := newDAVPostgresStoreCountingRowBytes(t)
			ctx := t.Context()
			owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
			if err != nil {
				t.Fatal(err)
			}
			var target string
			var bodyReads func() []string
			if domain == "calendar" {
				calendar, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Large"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: calendar.ID, UID: "doomed", ResourceName: "doomed", RawICAL: largeCalendarObject("doomed", largeMemberBody), ETag: "e"}); err != nil {
					t.Fatal(err)
				}
				recorder := &bodyReadingEvents{EventRepository: db.Events}
				db.Events, bodyReads = recorder, func() []string { return recorder.bodyReads }
				target = fmt.Sprintf("/dav/calendars/%d/doomed.ics", calendar.ID)
			} else {
				book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Large"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "doomed", ResourceName: "doomed", RawVCard: vCardWithInlinePhoto("doomed", largeMemberBody), ETag: "e"}); err != nil {
					t.Fatal(err)
				}
				recorder := &bodyReadingContacts{ContactRepository: db.Contacts}
				db.Contacts, bodyReads = recorder, func() []string { return recorder.bodyReads }
				target = fmt.Sprintf("/dav/addressbooks/%d/doomed.vcf", book.ID)
			}
			h := NewDavServer(Options{Store: db})
			rowBytes.total.Store(0)

			if rr := serveDirectAs(h, owner, http.MethodDelete, target, "", ""); rr.Code != http.StatusNoContent {
				t.Fatalf("DELETE = %d, want 204: %s", rr.Code, rr.Body.String())
			}
			if got := rowBytes.total.Load(); got > unreadBodyBudget {
				t.Errorf("DELETE was returned %d octets by PostgreSQL, want at most %d: a %d-octet body was read", got, unreadBodyBudget, largeMemberBody)
			}
			if reads := bodyReads(); len(reads) != 0 {
				t.Errorf("DELETE read the member with its body through %v", reads)
			}
		})
	}
}

// A contact PUT checks whether another contact of the address book holds its
// UID by that contact's name alone, so it reads no contact's body: not when
// it creates a contact, not when it replaces one, and not when another
// contact, however large, holds the UID and the PUT is refused for it.
func TestPostgres_ContactPutReadsNoContactBody(t *testing.T) {
	for _, tc := range []struct {
		name     string
		target   string
		uid      string
		want     int
		noStored bool
	}{
		{name: "create", target: "new.vcf", uid: "new", want: http.StatusCreated},
		{name: "replace", target: "holder.vcf", uid: "holder", want: http.StatusNoContent},
		{name: "UID held at another name", target: "other.vcf", uid: "holder", want: http.StatusConflict, noStored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, rowBytes := newDAVPostgresStoreCountingRowBytes(t)
			ctx := t.Context()
			owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
			if err != nil {
				t.Fatal(err)
			}
			book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Large"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "holder", ResourceName: "holder", RawVCard: vCardWithInlinePhoto("holder", largeMemberBody), ETag: "e"}); err != nil {
				t.Fatal(err)
			}
			recorder := &bodyReadingContacts{ContactRepository: db.Contacts}
			db.Contacts = recorder
			h := NewDavServer(Options{Store: db})
			rowBytes.total.Store(0)

			rr := putResource(h, owner, fmt.Sprintf("/dav/addressbooks/%d/%s", book.ID, tc.target), buildVCard("3.0", "UID:"+tc.uid, "FN:Small"), nil)
			if rr.Code != tc.want {
				t.Fatalf("PUT = %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
			}
			if len(recorder.bodyReads) != 0 {
				t.Errorf("PUT read a contact with its body through %v", recorder.bodyReads)
			}
			// A refused PUT stores nothing, so nothing it is returned can be
			// the body of a contact it wrote.
			if got := rowBytes.total.Load(); tc.noStored && got > unreadBodyBudget {
				t.Errorf("refused PUT was returned %d octets by PostgreSQL, want at most %d: the holder's body was read", got, unreadBodyBudget)
			}
		})
	}
}

// The contact PUT finds the contact holding a UID through
// ListMetadataByUIDs, which returns the row GetByUID returns, without its
// body: contacts(address_book_id, uid) is unique, so a UID names at most one
// row, and the identity a conflict is reported by is the same, the legacy row
// stored under an empty name included, which answers at its UID.
func TestPostgres_ContactUIDMetadataReadMatchesGetByUID(t *testing.T) {
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	user, err := db.Users.UpsertOAuthUser(ctx, "uids", "uids@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "UIDs"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "named-uid", ResourceName: "named", RawVCard: buildVCard("3.0", "UID:named-uid", "FN:Named"), ETag: "e-named"}); err != nil {
		t.Fatal(err)
	}
	if err := execRetrySQLErr(ctx, db, `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag) VALUES ($1, 'legacy-uid', '', $2, 'e-legacy')`, book.ID, buildVCard("3.0", "UID:legacy-uid", "FN:Legacy")); err != nil {
		t.Fatal(err)
	}
	if err := execRetrySQLErr(ctx, db, `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag) VALUES ($1, 'named-uid', 'second', 'x', 'e')`, book.ID); err == nil {
		t.Fatal("a second contact holding one UID in one address book was stored")
	}
	for _, uid := range []string{"named-uid", "legacy-uid", "missing-uid"} {
		full, err := db.Contacts.GetByUID(ctx, book.ID, uid)
		if err != nil {
			t.Fatal(err)
		}
		metadata, err := db.Contacts.ListMetadataByUIDs(ctx, book.ID, []string{uid})
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case full == nil && len(metadata) == 0:
			if uid != "missing-uid" {
				t.Errorf("UID %q held by no contact", uid)
			}
		case full == nil || len(metadata) != 1:
			t.Errorf("UID %q: GetByUID = %+v, metadata read = %+v", uid, full, metadata)
		default:
			m := metadata[0]
			if m.ID != full.ID || m.AddressBookID != full.AddressBookID || m.UID != full.UID || m.ResourceName != full.ResourceName ||
				m.ETag != full.ETag || !m.LastModified.Equal(full.LastModified) || contactResourceName(m) != contactResourceName(*full) ||
				m.RawVCard != "" || m.BodySize != len(full.RawVCard) {
				t.Errorf("UID %q: metadata read %+v, GetByUID %+v", uid, m, *full)
			}
		}
	}
}

// A DELETE decided on a member read without its body is refused by the store,
// and retried against what the retry reads, whenever the member changed after
// that read, as one decided on the body is: rewritten under the same entity
// tag (the retry's If-Match still holds and the member goes), replaced under
// another tag (the retry answers 412 and the member stays), removed and
// stored again as it was (the retry deletes the new row), or removed (the
// retry finds nothing, 404).
func TestPostgres_MemberDeleteRefusesAMemberChangedAfterItsRead(t *testing.T) {
	for _, domain := range retryDomains() {
		for _, tc := range []struct {
			name        string
			change      func(ctx context.Context, db *store.Store, collection int64) error
			wantStatus  int
			wantRetains bool
			wantReads   int
		}{
			{
				name: "body rewritten under the same entity tag",
				change: func(ctx context.Context, db *store.Store, collection int64) error {
					return execRetrySQLErr(ctx, db, `UPDATE `+domain.table+` SET `+domain.bodyColumn+` = $3 WHERE `+domain.collectionColumn+` = $1 AND uid = $2`,
						collection, "x", domain.body("x", "Rewritten"))
				},
				wantStatus: http.StatusNoContent, wantReads: 2,
			},
			{
				name: "replaced under another entity tag",
				change: func(ctx context.Context, db *store.Store, collection int64) error {
					return execRetrySQLErr(ctx, db, `UPDATE `+domain.table+` SET `+domain.bodyColumn+` = $3, etag = 'concurrent' WHERE `+domain.collectionColumn+` = $1 AND uid = $2`,
						collection, "x", domain.body("x", "Concurrent"))
				},
				wantStatus: http.StatusPreconditionFailed, wantRetains: true, wantReads: 2,
			},
			{
				name: "removed and stored again as it was",
				change: func(ctx context.Context, db *store.Store, collection int64) error {
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					defer tx.Rollback()
					where := ` WHERE ` + domain.collectionColumn + ` = $1 AND uid = 'x'`
					columns := domain.collectionColumn + `, uid, resource_name, ` + domain.bodyColumn + `, etag`
					if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE kept ON COMMIT DROP AS SELECT `+columns+` FROM `+domain.table+where, collection); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, `DELETE FROM `+domain.table+where, collection); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, `INSERT INTO `+domain.table+` (`+columns+`) SELECT `+columns+` FROM kept`); err != nil {
						return err
					}
					return tx.Commit()
				},
				wantStatus: http.StatusNoContent, wantReads: 2,
			},
			{
				name: "removed",
				change: func(ctx context.Context, db *store.Store, collection int64) error {
					return execRetrySQLErr(ctx, db, `DELETE FROM `+domain.table+` WHERE `+domain.collectionColumn+` = $1 AND uid = $2`, collection, "x")
				},
				wantStatus: http.StatusNotFound, wantReads: 1,
			},
		} {
			t.Run(domain.name+"/"+tc.name, func(t *testing.T) {
				db := newDAVPostgresStore(t)
				user, err := db.Users.UpsertOAuthUser(t.Context(), "owner", "owner@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				collection := domain.create(t, db, user, "work")
				target := fmt.Sprintf("%s%d/x%s", domain.prefix, collection, domain.extension)
				if rr := serveRetryRequest(NewDavServer(Options{Store: db}), user, http.MethodPut, target, domain.body("x", "Original"), map[string]string{"Content-Type": domain.contentType}); rr.Code != http.StatusCreated {
					t.Fatalf("seed: %d %s", rr.Code, rr.Body.String())
				}
				etag, _ := domain.member(t, db, collection, "x")
				domain.onFirstRead(db, collection, func() error { return tc.change(context.Background(), db, collection) })
				reads := func() int {
					if events, ok := db.Events.(*eventReadMutation); ok {
						return events.calls
					}
					return db.Contacts.(*contactReadMutation).calls
				}

				rr := serveRetryRequest(NewDavServer(Options{Store: db}), user, http.MethodDelete, target, "", map[string]string{"If-Match": `"` + etag + `"`})
				if rr.Code != tc.wantStatus {
					t.Fatalf("DELETE = %d, want %d: %s", rr.Code, tc.wantStatus, rr.Body.String())
				}
				if stored, _ := domain.member(t, db, collection, "x"); (stored != "") != tc.wantRetains {
					t.Fatalf("member stored with tag %q after DELETE = %d, want it retained = %v", stored, rr.Code, tc.wantRetains)
				}
				if got := reads(); got != tc.wantReads {
					t.Fatalf("the handler found the member %d times, want %d: the store's check of the first attempt must have refused it", got, tc.wantReads)
				}
			})
		}
	}
}
