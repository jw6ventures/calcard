package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// sharedBookSyncFixture is an address book of contact-1 to contact-N, in
// change-stream order, that guest may read through the book's ACL.
type sharedBookSyncFixture struct {
	t     *testing.T
	db    *store.Store
	h     *DavServer
	guest *store.User
	book  int64
	root  string
}

func newSharedBookSyncFixture(t *testing.T, contacts int) *sharedBookSyncFixture {
	t.Helper()
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	guest, err := db.Users.UpsertOAuthUser(ctx, "guest", "guest@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Shared"})
	if err != nil {
		t.Fatal(err)
	}
	f := &sharedBookSyncFixture{t: t, db: db, h: NewDavServer(Options{Store: db}), guest: guest, book: book.ID,
		root: fmt.Sprintf("/dav/addressbooks/%d", book.ID)}
	f.setRead(f.root, true)
	for i := 1; i <= contacts; i++ {
		f.put(fmt.Sprintf("contact-%d", i), "v1")
	}
	return f
}

func (f *sharedBookSyncFixture) put(name, etag string) {
	f.t.Helper()
	if _, err := f.db.Contacts.Upsert(f.t.Context(), store.Contact{AddressBookID: f.book, UID: name, ResourceName: name,
		RawVCard: buildVCard("3.0", "UID:"+name, "FN:"+name), ETag: etag}); err != nil {
		f.t.Fatalf("put %s: %v", name, err)
	}
}

func (f *sharedBookSyncFixture) setRead(path string, grant bool) {
	f.t.Helper()
	if err := f.db.ACLEntries.SetACL(f.t.Context(), path, []store.ACLEntry{
		{PrincipalHref: acl.PrincipalHref(f.guest.ID), IsGrant: grant, Privilege: "read"}}); err != nil {
		f.t.Fatalf("set ACL of %s: %v", path, err)
	}
}

func (f *sharedBookSyncFixture) deny(name string) { f.setRead(f.root+"/"+name, false) }

func (f *sharedBookSyncFixture) remove(name string) {
	f.t.Helper()
	contact, err := f.db.Contacts.GetByResourceName(f.t.Context(), f.book, name)
	if err != nil || contact == nil {
		f.t.Fatalf("read %s: %v, %v", name, contact, err)
	}
	if err := f.db.DeleteContactAndState(f.t.Context(), f.book, store.ContactDAVResourceState(contact), f.root+"/"+name, nil); err != nil {
		f.t.Fatalf("delete %s: %v", name, err)
	}
}

func (f *sharedBookSyncFixture) report(token string, limit int) *httptest.ResponseRecorder {
	req := httptest.NewRequest("REPORT", f.root+"/", strings.NewReader(syncCollectionLimitBody(token, limit)))
	req = req.WithContext(auth.WithUser(req.Context(), f.guest))
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req)
	return rr
}

func (f *sharedBookSyncFixture) walk(token string, limit int) syncWalk {
	f.t.Helper()
	return walkSync(f.t, func(token string) *httptest.ResponseRecorder { return f.report(token, limit) }, f.root+"/", token, 20)
}

func (f *sharedBookSyncFixture) href(name string) string { return f.root + "/" + name + ".vcf" }

func (f *sharedBookSyncFixture) assertRefusedWithoutNaming(rr *httptest.ResponseRecorder, name string) {
	f.t.Helper()
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "valid-sync-token") {
		f.t.Fatalf("sync = %d, want 403 DAV:valid-sync-token; body: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), name) {
		f.t.Fatalf("the refusal names %s: %s", name, rr.Body.String())
	}
}

// Deleting a contact clears its ACL, so the denial has to outlive it on the
// tombstone: a sharee denied the contact is never told its name.
func TestPostgres_AddressBookSyncNeverNamesADeletedContactTheShareeWasDenied(t *testing.T) {
	f := newSharedBookSyncFixture(t, 2)
	f.deny("contact-1")
	token := f.walk("", 10).token
	f.remove("contact-1")

	f.assertRefusedWithoutNaming(f.report(token, 10), "contact-1")

	again := f.walk("", 10)
	if _, named := again.state[f.href("contact-1")]; named || !again.state[f.href("contact-2")] {
		t.Fatalf("resynchronization = %v, want contact-2 alone", again.state)
	}
	if rr := f.report(again.token, 10); rr.Code != http.StatusMultiStatus {
		t.Fatalf("the token after the resynchronization = %d: %s", rr.Code, rr.Body.String())
	}
}

func TestPostgres_AddressBookSyncStillReportsADeletedReadableContact(t *testing.T) {
	f := newSharedBookSyncFixture(t, 3)
	f.deny("contact-3")
	token := f.walk("", 10).token
	f.remove("contact-1")

	walk := f.walk(token, 10)
	if present, named := walk.state[f.href("contact-1")]; len(walk.state) != 1 || !named || present {
		t.Fatalf("sync = %v, want the removal of contact-1 alone", walk.state)
	}
}

// A client part way through its first listing already holds the contacts of
// the pages it read. When one becomes unreadable the listing cannot say so
// without naming it, so its token is refused rather than carried to an end
// that leaves the client holding the contact.
func TestPostgres_AddressBookListingRefusesItsTokenOnceAContactIsRevoked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		revoke func(f *sharedBookSyncFixture)
	}{
		{"denied", func(f *sharedBookSyncFixture) { f.deny("contact-1") }},
		{"denied then deleted", func(f *sharedBookSyncFixture) { f.deny("contact-1"); f.remove("contact-1") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSharedBookSyncFixture(t, 4)
			first := decodeMultistatus(t, f.report("", 2))
			first.assertHrefs(t, f.href("contact-1"), f.href("contact-2"), f.root+"/")
			tc.revoke(f)

			token := first.SyncToken
			refused := false
			for page := 0; page < 10 && !refused; page++ {
				rr := f.report(token, 2)
				if rr.Code != http.StatusMultiStatus {
					f.assertRefusedWithoutNaming(rr, "contact-1")
					refused = true
					continue
				}
				if strings.Contains(rr.Body.String(), "contact-1") {
					t.Fatalf("the listing names contact-1: %s", rr.Body.String())
				}
				next := decodeMultistatus(t, rr).SyncToken
				if next == token {
					break
				}
				token = next
			}
			if !refused {
				t.Fatal("the listing ended without refusing its token; the client still holds contact-1")
			}

			restarted := f.walk("", 2)
			if _, named := restarted.state[f.href("contact-1")]; named || restarted.present() != 3 {
				t.Fatalf("restarted listing = %v, want the three readable contacts", restarted.state)
			}
		})
	}
}

// An unreadable contact the listing began with was never sent, so reaching
// it, or the tombstone it left before the listing began, refuses nothing:
// a refusal would restart the listing forever.
func TestPostgres_AddressBookListingPassesOverContactsUnreadableFromTheStart(t *testing.T) {
	f := newSharedBookSyncFixture(t, 6)
	f.deny("contact-2")
	f.deny("contact-4")
	f.remove("contact-4")
	f.put("contact-6", "v2")

	walk := f.walk("", 1)
	for _, name := range []string{"contact-2", "contact-4"} {
		if _, named := walk.state[f.href(name)]; named {
			t.Errorf("the listing names %s: %v", name, walk.state)
		}
	}
	if walk.present() != 4 {
		t.Fatalf("listing = %v, want the four readable contacts", walk.state)
	}
}

// Changes to contacts that stay readable are reported to a listing under way.
func TestPostgres_AddressBookListingReportsReadableChangesBetweenPages(t *testing.T) {
	f := newSharedBookSyncFixture(t, 5)
	walk := walkSyncChanging(t, func(token string) *httptest.ResponseRecorder { return f.report(token, 2) }, f.root+"/", "", 20, func(page int) {
		if page == 1 {
			f.remove("contact-1")
			f.put("contact-2", "v2")
		}
	})
	if present, named := walk.state[f.href("contact-1")]; !named || present {
		t.Errorf("contact-1 was removed but the client holds %v", walk.state)
	}
	if walk.present() != 4 || walk.reported[f.href("contact-2")] != 2 {
		t.Errorf("listing = %v reported %v, want four contacts and contact-2 twice", walk.state, walk.reported)
	}
}

// contactsPastOneACLRead is how many contacts, each with an ACL of
// maxACLEntries, take a page past what one read of ACL entries settles.
const contactsPastOneACLRead = maxACLEntriesPerRead/maxACLEntries + 2

// fillACL stores an ACL of maxACLEntries at the contact's path that grants
// other principals read and leaves guest to the book's ACL.
func (f *sharedBookSyncFixture) fillACL(name string) {
	f.t.Helper()
	grants := make([]store.ACLEntry, maxACLEntries)
	for i := range grants {
		grants[i] = store.ACLEntry{PrincipalHref: acl.PrincipalHref(int64(1_000_000 + i)), IsGrant: true, Privilege: "read", Position: i}
	}
	if err := f.db.ACLEntries.SetACL(f.t.Context(), f.root+"/"+name, grants); err != nil {
		f.t.Fatalf("set ACL of %s: %v", name, err)
	}
}

// The removals of one page can carry more stored ACL entries than one read
// takes (maxACLEntriesPerRead), and none is decided before its own are read.
// The ACLs are stored after the deletions, so no tombstone records the denial
// and only the read that reaches the last contact can find it.
func TestPostgres_AddressBookSyncDecidesRemovalsAcrossACLReads(t *testing.T) {
	const contacts = contactsPastOneACLRead
	for _, denyLast := range []bool{false, true} {
		t.Run(fmt.Sprintf("denyLast=%t", denyLast), func(t *testing.T) {
			f := newSharedBookSyncFixture(t, contacts)
			token := f.walk("", contacts+1).token
			last := fmt.Sprintf("contact-%d", contacts)
			for i := 1; i <= contacts; i++ {
				name := fmt.Sprintf("contact-%d", i)
				f.remove(name)
				if denyLast && name == last {
					f.deny(name)
					continue
				}
				f.fillACL(name)
			}

			if denyLast {
				f.assertRefusedWithoutNaming(f.report(token, contacts+1), last)
				return
			}
			walk := f.walk(token, contacts+1)
			if len(walk.state) != contacts || walk.present() != 0 {
				t.Fatalf("sync = %v, want the removal of all %d contacts", walk.state, contacts)
			}
		})
	}
}

// A denied contact past the first ACL read of a listing's page stays out of
// it, and those before it are listed.
func TestPostgres_AddressBookListingDecidesContactsAcrossACLReads(t *testing.T) {
	const contacts = contactsPastOneACLRead
	f := newSharedBookSyncFixture(t, contacts)
	last := fmt.Sprintf("contact-%d", contacts)
	for i := 1; i < contacts; i++ {
		f.fillACL(fmt.Sprintf("contact-%d", i))
	}
	// Denied last, so the change stream lists it after the others.
	f.deny(last)

	walk := f.walk("", contacts+1)
	if _, named := walk.state[f.href(last)]; named {
		t.Errorf("the listing names %s, which guest was denied", last)
	}
	if walk.pages != 1 || walk.present() != contacts-1 {
		t.Errorf("listing = %d contacts over %d pages, want %d on one", walk.present(), walk.pages, contacts-1)
	}
}
