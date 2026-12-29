package contacts

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"strings"
	"testing"
	"weak"

	"github.com/lib/pq"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// Text is stored as UTF-8, so octets that are not UTF-8, and NUL, are refused
// with the card rather than failing in the database.
func TestRawVCardRefusesOctetsItCannotStore(t *testing.T) {
	for name, card := range map[string]string{
		"latin-1 bytes": "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:l1\r\nFN:Ren\xe9\r\nEND:VCARD\r\n",
		"NUL":           "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:n1\r\nFN:a\x00b\r\nEND:VCARD\r\n",
		"escape":        "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:e1\r\nFN:a\x1bb\r\nEND:VCARD\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newTestService()
			if _, _, err := svc.CreateContact(context.Background(), owner, 1, UpsertInput{RawVCard: card}); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("CreateContact() error = %v, want ErrBadRequest", err)
			}
		})
	}
}

func TestImportSkipsUnstorableOctetsAndKeepsGoing(t *testing.T) {
	svc, _ := newTestService()
	file := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:l1\r\nFN:Ren\xe9\r\nEND:VCARD\r\n" +
		"BEGIN:VCARD\r\nVERSION:2.1\r\nFN:Photo\r\nPHOTO;ENCODING=BASE64:\r\n AA\x00A\r\n\r\nEND:VCARD\r\n" +
		"BEGIN:VCARD\r\nVERSION:3.0\r\nUID:ok\r\nFN:Fine\r\nEND:VCARD\r\n"
	result, err := svc.ImportVCards(context.Background(), owner, 1, file)
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	if result.Imported != 1 || len(result.Skipped) != 2 {
		t.Fatalf("result = %+v, want 1 imported and 2 skipped", result)
	}
	for _, skip := range result.Skipped {
		if skip.Code != ImportSkipMalformed {
			t.Errorf("card %d code = %q, want malformed (%s)", skip.Card, skip.Code, skip.Reason)
		}
	}
}

// A file concatenated from Windows exports starts each card with a byte order
// mark; every card is imported, and none is stored with the mark.
func TestImportReadsCardsPastByteOrderMarks(t *testing.T) {
	svc, _ := newTestService()
	const bom = "\xef\xbb\xbf"
	file := bom + "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:first\r\nFN:First\r\nEND:VCARD\r\n" +
		bom + "BEGIN:VCARD\r\nVERSION:2.1\r\nUID:second\r\nFN;ENCODING=QUOTED-PRINTABLE:Jos=C3=A9\r\nEND:VCARD\r\n"
	result, err := svc.ImportVCards(context.Background(), owner, 1, file)
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	if result.Imported != 2 || len(result.Skipped) != 0 {
		t.Fatalf("result = %+v, want both cards imported", result)
	}
	for _, uid := range []string{"first", "second"} {
		c, err := svc.store.Contacts.GetByUID(context.Background(), 1, uid)
		if err != nil || c == nil {
			t.Fatalf("contact %q not stored: %v", uid, err)
		}
		if strings.Contains(c.RawVCard, bom) {
			t.Errorf("contact %q was stored with a byte order mark: %q", uid, c.RawVCard)
		}
	}
}

// failingUpsertContacts fails the write of one UID the way PostgreSQL refuses
// a value it cannot store.
type failingUpsertContacts struct {
	*fakeContacts
	uid string
	err error
}

func (f *failingUpsertContacts) Upsert(ctx context.Context, c store.Contact) (*store.Contact, error) {
	if c.UID == f.uid {
		return nil, f.err
	}
	return f.fakeContacts.Upsert(ctx, c)
}

func TestImportTreatsAStoreDataErrorAsASkip(t *testing.T) {
	svc, _ := newTestService()
	base := svc.store.Contacts.(*fakeContacts)
	svc.store.Contacts = &failingUpsertContacts{fakeContacts: base, uid: "bad", err: &pq.Error{Code: "22021", Message: "invalid byte sequence"}}
	file := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:bad\r\nFN:Bad\r\nEND:VCARD\r\n" +
		"BEGIN:VCARD\r\nVERSION:3.0\r\nUID:good\r\nFN:Good\r\nEND:VCARD\r\n"
	result, err := svc.ImportVCards(context.Background(), owner, 1, file)
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	if result.Imported != 1 || len(result.Skipped) != 1 || result.Skipped[0].Code != ImportSkipMalformed {
		t.Fatalf("result = %+v", result)
	}
	if strings.Contains(result.Skipped[0].Reason, "invalid byte sequence") {
		t.Errorf("reason leaks the database message: %q", result.Skipped[0].Reason)
	}

	svc.store.Contacts = &failingUpsertContacts{fakeContacts: base, uid: "down", err: errors.New("connection refused")}
	if _, err := svc.ImportVCards(context.Background(), owner, 1, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:down\r\nFN:Down\r\nEND:VCARD\r\n"); err == nil {
		t.Fatal("an infrastructure failure was reported as a skipped card")
	}
}

// A 2.1 card's UID can be quoted-printable; the import identifies the card by
// the UID it stores, so re-importing replaces rather than duplicates.
func TestImportIdentifiesAVCard21CardByItsDecodedUID(t *testing.T) {
	svc, _ := newTestService()
	storeCard(svc, "a=1", "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:a=1\r\nFN:Old\r\nN:;;;;\r\nEND:VCARD\r\n")
	result, err := svc.ImportVCards(context.Background(), owner, 1, "BEGIN:VCARD\r\nVERSION:2.1\r\nUID;ENCODING=QUOTED-PRINTABLE:a=3D1\r\nFN:New\r\nEND:VCARD\r\n")
	if err != nil || result.Imported != 1 {
		t.Fatalf("ImportVCards = %+v, %v", result, err)
	}
	if c := storedContact(t, svc, 1, "a=1"); !strings.Contains(c.RawVCard, "FN:New") {
		t.Fatalf("the stored contact was not replaced:\n%s", c.RawVCard)
	}
	if n := len(svc.store.Contacts.(*fakeContacts).items); n != 2 {
		t.Fatalf("the book holds %d contacts, want the original two", n)
	}
}

// A contact another client creates between CreateContact's check and its write
// is not overwritten.
func TestCreateContactDoesNotOverwriteAConcurrentCreate(t *testing.T) {
	svc, _ := newTestService()
	base := svc.store.Contacts.(*fakeContacts)
	svc.store.Contacts = &concurrentWriteContacts{fakeContacts: base, write: func() {
		base.items["1:race"] = store.Contact{AddressBookID: 1, UID: "race", ResourceName: "race", ETag: "theirs", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:race\r\nFN:Theirs\r\nEND:VCARD\r\n"}
	}}
	_, _, err := svc.CreateContact(context.Background(), owner, 1, UpsertInput{RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:race\r\nFN:Mine\r\nEND:VCARD\r\n"})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("CreateContact() error = %v, want ErrConflict", err)
	}
	if got := base.items["1:race"].RawVCard; !strings.Contains(got, "FN:Theirs") {
		t.Fatalf("the concurrent contact was overwritten:\n%s", got)
	}
}

func TestImportUpdatesAContactCreatedConcurrently(t *testing.T) {
	svc, _ := newTestService()
	base := svc.store.Contacts.(*fakeContacts)
	svc.store.Contacts = &concurrentWriteContacts{fakeContacts: base, write: func() {
		base.items["1:race"] = store.Contact{AddressBookID: 1, UID: "race", ResourceName: "race", ETag: "theirs", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:race\r\nFN:Theirs\r\nEND:VCARD\r\n"}
	}}
	result, err := svc.ImportVCards(context.Background(), owner, 1, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:race\r\nFN:Imported\r\nEND:VCARD\r\n")
	if err != nil || result.Imported != 1 {
		t.Fatalf("ImportVCards = %+v, %v", result, err)
	}
	if got := base.items["1:race"].RawVCard; !strings.Contains(got, "FN:Imported") {
		t.Fatalf("import did not replace the concurrently created contact:\n%s", got)
	}
}

// revokingACL withdraws the sharee's write grant when the store checks the
// write's ACL guard: the second ListByResources, after the service pinned the
// entries with the first and decided the write on them.
type revokingACL struct {
	*fakeACL
	calls int
}

func (r *revokingACL) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	r.calls++
	if r.calls == 2 {
		kept := r.entries[:0:0]
		for _, e := range r.entries {
			if !(e.IsGrant && e.Privilege == "write") {
				kept = append(kept, e)
			}
		}
		r.entries = kept
	}
	return r.fakeACL.ListByResources(ctx, paths)
}

func TestUpdateContactRechecksAnACLChangedBeforeTheWrite(t *testing.T) {
	svc, aclRepo := newTestService()
	ctx := context.Background()
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	svc.store.ACLEntries = &revokingACL{fakeACL: aclRepo}
	_, _, err := svc.UpdateContact(ctx, sharee, 1, "c1", UpsertInput{RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:c1\r\nFN:Sharee Edit\r\nEND:VCARD\r\n"})
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("UpdateContact() error = %v, want ErrForbidden after the grant was withdrawn", err)
	}
	if c := storedContact(t, svc, 1, "c1"); strings.Contains(c.RawVCard, "Sharee Edit") {
		t.Fatalf("the write went through a withdrawn grant:\n%s", c.RawVCard)
	}
}

// A contact-level write grant committed while the viewer role is being written
// is swept after it.
func TestDowngradeSweepsAWriteGrantAddedDuringTheRoleWrite(t *testing.T) {
	svc, aclRepo := newTestService()
	ctx := context.Background()
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	aclRepo.raceWrite = func() {
		aclRepo.raceWrite = nil
		aclRepo.entries = append(aclRepo.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1/c1", PrincipalHref: sharePrincipalHref(sharee.ID), IsGrant: true, Privilege: "write"})
	}
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, false); err != nil {
		t.Fatal(err)
	}
	if granted, _, _ := svc.privilegeDecision(ctx, sharee, 1, "c1", "write-content"); granted {
		t.Fatalf("viewer kept a write grant on c1: %#v", aclRepo.entries)
	}
}

// A grant withdrawn while a create is in flight is re-decided, so the sharee
// is told they may not write rather than that the UID already exists.
func TestCreateContactRedecidesAnACLChangedBeforeTheWrite(t *testing.T) {
	svc, aclRepo := newTestService()
	ctx := context.Background()
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	svc.store.ACLEntries = &revokingACL{fakeACL: aclRepo}
	_, _, err := svc.CreateContact(ctx, sharee, 1, UpsertInput{RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:fresh\r\nFN:Fresh\r\nEND:VCARD\r\n"})
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("CreateContact() error = %v, want ErrForbidden", err)
	}
	if c, _ := svc.store.Contacts.GetByUID(ctx, 1, "fresh"); c != nil {
		t.Fatal("the create went through a withdrawn grant")
	}
}

// A grant withdrawn while a delete is in flight is re-decided, so the delete
// does not go through it.
func TestDeleteContactRechecksAnACLChangedBeforeTheWrite(t *testing.T) {
	svc, aclRepo := newTestService()
	ctx := context.Background()
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	svc.store.ACLEntries = &revokingACL{fakeACL: aclRepo}
	if err := svc.DeleteContact(ctx, sharee, 1, "c1", "", ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("DeleteContact() error = %v, want ErrForbidden after the grant was withdrawn", err)
	}
	if c, _ := svc.store.Contacts.GetByUID(ctx, 1, "c1"); c == nil {
		t.Fatal("the delete went through a withdrawn grant")
	}
}

// A grant withdrawn while a move is in flight is re-decided, so the move does
// not go through it.
func TestMoveContactRechecksAnACLChangedBeforeTheWrite(t *testing.T) {
	svc, aclRepo := newTestService()
	ctx := context.Background()
	svc.store.AddressBooks.(*fakeAB).books[2] = &store.AddressBook{ID: 2, UserID: sharee.ID, Name: "Sharee book"}
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	svc.store.ACLEntries = &revokingACL{fakeACL: aclRepo}
	if err := svc.MoveContact(ctx, sharee, 1, 2, "c1"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("MoveContact() error = %v, want ErrForbidden after the grant was withdrawn", err)
	}
}

// A stored contact whose resource name is blank has no DAV path, so deleting
// or moving it reports it missing rather than failing.
// A resource name is used as it is stored. A contact named " " is the
// resource CardDAV serves at /%20.vcf, and its owner moves and deletes it as
// any other.
func TestDeleteAndMoveReachAContactWithABlankResourceName(t *testing.T) {
	ctx := context.Background()
	withBlankContact := func() *Service {
		svc, _ := newTestService()
		svc.store.AddressBooks.(*fakeAB).books[2] = &store.AddressBook{ID: 2, UserID: owner.ID, Name: "Second book"}
		svc.store.Contacts.(*fakeContacts).items["1:blank"] = store.Contact{AddressBookID: 1, UID: "blank", ResourceName: " ", ETag: "b"}
		return svc
	}
	if err := withBlankContact().MoveContact(ctx, owner, 1, 2, "blank"); err != nil {
		t.Fatalf("MoveContact() error = %v", err)
	}
	if err := withBlankContact().DeleteContact(ctx, owner, 1, "blank", "", ""); err != nil {
		t.Fatalf("DeleteContact() error = %v", err)
	}
}

// Removing a contact from a book, by deleting or moving it, is decided as a
// CardDAV DELETE or MOVE of it is: DAV:unbind on the book (RFC 3744 section
// 3.10), and some privilege on the contact, which its own ACL decides ahead of
// the book's. A user denied every privilege on the contact is answered as for
// a contact that is not there.
func TestContactRemovalIsDecidedAsDAVDecidesIt(t *testing.T) {
	const (
		noShare = iota
		viewer
		editor
	)
	entry := func(resourcePath, principal string, grant bool, privilege string, position int) store.ACLEntry {
		return store.ACLEntry{ResourcePath: resourcePath, PrincipalHref: principal, IsGrant: grant, Privilege: privilege, Position: position}
	}
	cases := []struct {
		name    string
		user    *store.User
		share   int
		entries []store.ACLEntry
		want    error
		// wantMove is the move's answer where it is not want.
		wantMove error
	}{
		{
			name: "a grant on the contact alone does not reach the book",
			user: stranger,
			entries: []store.ACLEntry{
				entry("/dav/addressbooks/1/c1", sharePrincipalHref(stranger.ID), true, "read", 0),
				entry("/dav/addressbooks/1/c1", sharePrincipalHref(stranger.ID), true, "write", 1),
			},
			want: ErrForbidden,
		},
		{
			name:     "a grant without read on the contact alone",
			user:     stranger,
			entries:  []store.ACLEntry{entry("/dav/addressbooks/1/c1", sharePrincipalHref(stranger.ID), true, "write", 0)},
			want:     ErrForbidden,
			wantMove: ErrNotFound,
		},
		{
			name:  "write on the book with the contact granting read and denying write",
			user:  sharee,
			share: editor,
			entries: []store.ACLEntry{
				entry("/dav/addressbooks/1/c1", sharePrincipalHref(sharee.ID), true, "read", 0),
				entry("/dav/addressbooks/1/c1", sharePrincipalHref(sharee.ID), false, "write", 1),
			},
		},
		{
			name:    "a group principal denied everything on the contact",
			user:    sharee,
			share:   editor,
			entries: []store.ACLEntry{entry("/dav/addressbooks/1/c1", acl.PrincipalAuthenticated, false, "all", 0)},
			want:    ErrNotFound,
		},
		{
			name:    "a deny stored at another contact's path, the name with .vcf",
			user:    sharee,
			share:   editor,
			entries: []store.ACLEntry{entry("/dav/addressbooks/1/c1.vcf", sharePrincipalHref(sharee.ID), false, "all", 0)},
			want:    nil,
		},
		{
			name:  "read on the book alone",
			user:  sharee,
			share: viewer,
			want:  ErrForbidden,
		},
		{
			name: "no entry at all",
			user: stranger,
			want: ErrNotFound,
		},
	}
	for _, tc := range cases {
		for _, operation := range []string{"delete", "move"} {
			t.Run(tc.name+"/"+operation, func(t *testing.T) {
				svc, aclRepo := newTestService()
				ctx := context.Background()
				svc.store.AddressBooks.(*fakeAB).books[4] = &store.AddressBook{ID: 4, UserID: tc.user.ID, Name: "Own book"}
				if tc.share != noShare {
					if err := svc.ShareAddressBook(ctx, owner, 1, tc.user.ID, tc.share == editor); err != nil {
						t.Fatal(err)
					}
				}
				aclRepo.entries = append(aclRepo.entries, tc.entries...)
				want := tc.want
				var err error
				if operation == "delete" {
					err = svc.DeleteContact(ctx, tc.user, 1, "c1", "", "")
				} else {
					if tc.wantMove != nil {
						want = tc.wantMove
					}
					err = svc.MoveContact(ctx, tc.user, 1, 4, "c1")
				}
				if want == nil && err != nil {
					t.Fatalf("%s error = %v, want it allowed", operation, err)
				}
				if want != nil && !errors.Is(err, want) {
					t.Fatalf("%s error = %v, want %v", operation, err, want)
				}
				_, kept := svc.store.Contacts.(*fakeContacts).items["1:c1"]
				if operation == "delete" && kept != (tc.want != nil) {
					t.Fatalf("contact kept = %v after the delete returned %v", kept, err)
				}
			})
		}
	}
}

// Moving a contact into a book the user reads would disclose one they may not
// read, so it is answered as a missing contact is; deleting it is not refused.
func TestMoveToAnotherBookRequiresReadOnTheContact(t *testing.T) {
	ctx := context.Background()
	svc, aclRepo := newTestService()
	svc.store.AddressBooks.(*fakeAB).books[4] = &store.AddressBook{ID: 4, UserID: sharee.ID, Name: "Own book"}
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	aclRepo.entries = append(aclRepo.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1/c1", PrincipalHref: sharePrincipalHref(sharee.ID), Privilege: "read"})
	before := maps.Clone(svc.store.Contacts.(*fakeContacts).items)

	for _, destination := range []int64{4, 999} {
		unreadable := svc.MoveContact(ctx, sharee, 1, destination, "c1")
		absent := svc.MoveContact(ctx, sharee, 1, destination, "absent")
		if !errors.Is(unreadable, ErrNotFound) || unreadable != absent {
			t.Errorf("MoveContact() to book %d = %v, want the missing contact's %v", destination, unreadable, absent)
		}
	}
	if after := svc.store.Contacts.(*fakeContacts).items; !maps.Equal(before, after) {
		t.Fatalf("a refused move changed the books: %v, was %v", after, before)
	}
	if err := svc.DeleteContact(ctx, sharee, 1, "c1", "", ""); err != nil {
		t.Fatalf("DeleteContact() error = %v, want it allowed", err)
	}
}

// Only a move to another book answers a contact denying the user everything by
// the book's refusal; one staying in its book tells them nothing is there.
func TestMoveOfAContactDenyingEverythingFromABookWithoutUnbind(t *testing.T) {
	ctx := context.Background()
	svc, aclRepo := newTestService()
	svc.store.AddressBooks.(*fakeAB).books[4] = &store.AddressBook{ID: 4, UserID: sharee.ID, Name: "Own book"}
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, false); err != nil {
		t.Fatal(err)
	}
	aclRepo.entries = append(aclRepo.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1/c1", PrincipalHref: sharePrincipalHref(sharee.ID), Privilege: "all"})

	for destination, want := range map[int64]error{1: ErrNotFound, 4: ErrForbidden} {
		if err := svc.MoveContact(ctx, sharee, 1, destination, "c1"); !errors.Is(err, want) {
			t.Errorf("MoveContact() to book %d = %v, want %v", destination, err, want)
		}
	}
}

// A right on the contact other than read does not tell a user the book grants
// nothing that the contact exists.
func TestMoveOfAnUnreadableContactAnswersAsAbsentWhateverItGrants(t *testing.T) {
	ctx := context.Background()
	for _, privilege := range []string{"write", "write-content", "unbind"} {
		for _, bookDenies := range []bool{false, true} {
			svc, aclRepo := newTestService()
			svc.store.AddressBooks.(*fakeAB).books[4] = &store.AddressBook{ID: 4, UserID: stranger.ID, Name: "Own book"}
			aclRepo.entries = append(aclRepo.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1/c1", PrincipalHref: sharePrincipalHref(stranger.ID), IsGrant: true, Privilege: privilege})
			if bookDenies {
				aclRepo.entries = append(aclRepo.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1", PrincipalHref: sharePrincipalHref(stranger.ID), Privilege: "all"})
			}

			unreadable := svc.MoveContact(ctx, stranger, 1, 4, "c1")
			absent := svc.MoveContact(ctx, stranger, 1, 4, "absent")
			if !errors.Is(unreadable, ErrNotFound) || unreadable != absent {
				t.Errorf("contact grants %s, book denies %v: MoveContact() = %v, want the missing contact's %v", privilege, bookDenies, unreadable, absent)
			}
		}
	}
}

// churningACL commits a grant to an unrelated principal on the book right
// after each read of the book's entries, for the first changes reads, so the
// entries any write pinned have changed by the time the store re-checks them.
// The grant decides nothing the write depends on, but fails the guard.
type churningACL struct {
	*fakeACL
	changes int
}

func (c *churningACL) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	entries, err := c.fakeACL.ListByResources(ctx, paths)
	if c.changes > 0 {
		c.changes--
		principal := sharePrincipalHref(int64(1000 + len(c.entries)))
		c.entries = append(c.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1", PrincipalHref: principal, IsGrant: true, Privilege: "read", Position: 100 + len(c.entries)})
	}
	return entries, err
}

// A write the caller made conditional on the contact's ETag is not refused
// because only the ACL changed under it: the precondition is checked again
// against the contact, which still matches.
func TestConditionalWritesSurviveAnUnrelatedACLChange(t *testing.T) {
	writes := map[string]func(*Service) error{
		"create": func(svc *Service) error {
			_, _, err := svc.CreateContact(context.Background(), sharee, 1, UpsertInput{IfNoneMatch: "*", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:fresh\r\nFN:Fresh\r\nEND:VCARD\r\n"})
			return err
		},
		"update": func(svc *Service) error {
			_, _, err := svc.UpdateContact(context.Background(), sharee, 1, "c1", UpsertInput{IfMatch: "e1", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:c1\r\nFN:Edited\r\nEND:VCARD\r\n"})
			return err
		},
		"delete": func(svc *Service) error {
			return svc.DeleteContact(context.Background(), sharee, 1, "c1", "e1", "")
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			svc, aclRepo := newTestService()
			if err := svc.ShareAddressBook(context.Background(), owner, 1, sharee.ID, true); err != nil {
				t.Fatal(err)
			}
			svc.store.ACLEntries = &churningACL{fakeACL: aclRepo, changes: 1}
			if err := write(svc); err != nil {
				t.Fatalf("%s error = %v, want it to succeed on the next attempt", name, err)
			}
		})
	}
}

// A write whose ACL keeps changing under every attempt gives up as a conflict
// rather than as a failed precondition, and leaves the book as it was.
func TestWritesGiveUpWhenTheACLKeepsChanging(t *testing.T) {
	writes := map[string]func(*Service) error{
		"create": func(svc *Service) error {
			_, _, err := svc.CreateContact(context.Background(), sharee, 1, UpsertInput{IfNoneMatch: "*", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:fresh\r\nFN:Fresh\r\nEND:VCARD\r\n"})
			return err
		},
		"update": func(svc *Service) error {
			_, _, err := svc.UpdateContact(context.Background(), sharee, 1, "c1", UpsertInput{IfMatch: "e1", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:c1\r\nFN:Edited\r\nEND:VCARD\r\n"})
			return err
		},
		"delete": func(svc *Service) error {
			return svc.DeleteContact(context.Background(), sharee, 1, "c1", "e1", "")
		},
		"move": func(svc *Service) error {
			return svc.MoveContact(context.Background(), sharee, 1, 2, "c1")
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			svc, aclRepo := newTestService()
			svc.store.AddressBooks.(*fakeAB).books[2] = &store.AddressBook{ID: 2, UserID: sharee.ID, Name: "Sharee book"}
			if err := svc.ShareAddressBook(context.Background(), owner, 1, sharee.ID, true); err != nil {
				t.Fatal(err)
			}
			before := maps.Clone(svc.store.Contacts.(*fakeContacts).items)
			svc.store.ACLEntries = &churningACL{fakeACL: aclRepo, changes: 2 * maxUpdateAttempts}
			err := write(svc)
			if !errors.Is(err, ErrChangedConcurrently) || !errors.Is(err, ErrConflict) {
				t.Fatalf("%s error = %v, want ErrChangedConcurrently, a conflict", name, err)
			}
			if after := svc.store.Contacts.(*fakeContacts).items; !maps.Equal(before, after) {
				t.Fatalf("the book changed: %v, was %v", after, before)
			}
		})
	}
}

// A card whose contact keeps changing while the import retries it is reported
// as the calendar import reports an event: imported when the contact already
// holds what the card would store, else skipped as changed during the import,
// never as a UID another contact uses.
func TestImportReportsACardThatKeptChangingByWhatTheContactHolds(t *testing.T) {
	const card = "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:c1\r\nFN:Imported\r\nEND:VCARD\r\n"
	for _, tc := range []struct {
		name         string
		storedFirst  bool
		wantImported int
		wantSkip     ImportSkipCode
	}{
		{name: "the contact holds the card", storedFirst: true, wantImported: 1},
		{name: "the contact holds other content", wantSkip: ImportSkipChanged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, aclRepo := newTestService()
			if err := svc.ShareAddressBook(context.Background(), owner, 1, sharee.ID, true); err != nil {
				t.Fatal(err)
			}
			if tc.storedFirst {
				if result, err := svc.ImportVCards(context.Background(), sharee, 1, card); err != nil || result.Imported != 1 {
					t.Fatalf("first ImportVCards = %+v, %v", result, err)
				}
			}
			contacts := svc.store.Contacts.(*fakeContacts)
			before := contacts.items["1:c1"]
			svc.store.ACLEntries = &churningACL{fakeACL: aclRepo, changes: 4 * maxUpdateAttempts}

			result, err := svc.ImportVCards(context.Background(), sharee, 1, card)
			if err != nil {
				t.Fatal(err)
			}
			if result.Imported != tc.wantImported {
				t.Errorf("imported %d, want %d: %+v", result.Imported, tc.wantImported, result)
			}
			var gotSkip ImportSkipCode
			if len(result.Skipped) > 0 {
				gotSkip = result.Skipped[0].Code
			}
			if gotSkip != tc.wantSkip || len(result.Skipped) > 1 {
				t.Errorf("skipped %+v, want code %q", result.Skipped, tc.wantSkip)
			}
			if after := contacts.items["1:c1"]; after != before {
				t.Errorf("the contact changed: %+v, was %+v", after, before)
			}
		})
	}
}

// countingACL counts the reads of ACL entries.
type countingACL struct {
	*fakeACL
	reads int
}

func (c *countingACL) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	c.reads++
	return c.fakeACL.ListByResources(ctx, paths)
}

func (c *countingACL) ListByResource(ctx context.Context, resourcePath string) ([]store.ACLEntry, error) {
	c.reads++
	return c.fakeACL.ListByResource(ctx, resourcePath)
}

func (c *countingACL) ListByPrincipal(ctx context.Context, principalHref string) ([]store.ACLEntry, error) {
	c.reads++
	return c.fakeACL.ListByPrincipal(ctx, principalHref)
}

// A sharee's delete or move is decided from the ACL entries it pins for the
// store to re-check, so it reads the ACL once and the store reads it once
// more.
func TestRemovalReadsTheACLOnceForItsDecision(t *testing.T) {
	removals := map[string]func(*Service) error{
		"delete": func(svc *Service) error { return svc.DeleteContact(context.Background(), sharee, 1, "c1", "", "") },
		"move":   func(svc *Service) error { return svc.MoveContact(context.Background(), sharee, 1, 2, "c1") },
	}
	for name, remove := range removals {
		t.Run(name, func(t *testing.T) {
			svc, aclRepo := newTestService()
			svc.store.AddressBooks.(*fakeAB).books[2] = &store.AddressBook{ID: 2, UserID: owner.ID, Name: "Second book"}
			for _, bookID := range []int64{1, 2} {
				if err := svc.ShareAddressBook(context.Background(), owner, bookID, sharee.ID, true); err != nil {
					t.Fatal(err)
				}
			}
			counting := &countingACL{fakeACL: aclRepo}
			svc.store.ACLEntries = counting
			if err := remove(svc); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if counting.reads != 2 {
				t.Fatalf("%s read the ACL %d times, want once for its decision and once for the store's re-check", name, counting.reads)
			}
		})
	}
}

// A move into a book that is not there is refused as a move into a book the
// user may not bind into, and only after the source has been decided: a user
// with no privilege on the contact, or moving a contact that is not there, is
// told that first.
func TestMoveIntoAMissingBookIsRefusedAfterTheSourceChecks(t *testing.T) {
	svc, _ := newTestService()
	ctx := context.Background()
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := svc.MoveContact(ctx, sharee, 1, 999, "c1"); !errors.Is(err, ErrDestinationForbidden) {
		t.Fatalf("MoveContact() into a missing book error = %v, want ErrDestinationForbidden", err)
	}
	if err := svc.MoveContact(ctx, stranger, 1, 999, "c1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MoveContact() of a contact the user cannot see error = %v, want ErrNotFound", err)
	}
	if err := svc.MoveContact(ctx, sharee, 1, 999, "absent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MoveContact() of a missing contact error = %v, want ErrNotFound", err)
	}
}

// A contact's own ACL decides whether a sharee may move or delete it, ahead of
// the write the sharee holds on the book; one that denies them everything is
// answered as a contact that is not there.
func TestMoveAndDeleteContactHonourTheContactsOwnACL(t *testing.T) {
	svc, aclRepo := newTestService()
	ctx := context.Background()
	svc.store.AddressBooks.(*fakeAB).books[2] = &store.AddressBook{ID: 2, UserID: sharee.ID, Name: "Sharee book"}
	if err := svc.ShareAddressBook(ctx, owner, 1, sharee.ID, true); err != nil {
		t.Fatal(err)
	}
	aclRepo.entries = append(aclRepo.entries, store.ACLEntry{ResourcePath: "/dav/addressbooks/1/c1", PrincipalHref: sharePrincipalHref(sharee.ID), Privilege: "all"})
	if err := svc.MoveContact(ctx, sharee, 1, 2, "c1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MoveContact() error = %v, want ErrNotFound", err)
	}
	if err := svc.DeleteContact(ctx, sharee, 1, "c1", "", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteContact() error = %v, want ErrNotFound", err)
	}
	if c, _ := svc.store.Contacts.GetByUID(ctx, 1, "c1"); c == nil {
		t.Fatal("the contact was removed from the book")
	}
}

// retainedLookups records each window of contacts an import looks up and
// counts, at each lookup, how many earlier windows are still reachable. The
// contacts of a window share one marker allocated for it, which any copy of
// them shares too, so a window counts as reachable while the importer keeps
// any of its contacts, however it holds them.
type retainedLookups struct {
	store.ContactRepository
	windows []weak.Pointer[string]
	maxLive int
}

func (l *retainedLookups) ListMetadataByUIDs(ctx context.Context, bookID int64, uids []string) ([]store.Contact, error) {
	runtime.GC()
	live := 0
	for _, window := range l.windows {
		if window.Value() != nil {
			live++
		}
	}
	l.maxLive = max(l.maxLive, live)
	found, err := l.ContactRepository.ListMetadataByUIDs(ctx, bookID, uids)
	if len(found) > 0 {
		marker := new(string)
		*marker = fmt.Sprintf("window %d", len(l.windows))
		for i := range found {
			found[i].DisplayName = marker
		}
		l.windows = append(l.windows, weak.Make(marker))
	}
	return found, err
}

// Rejected cards never fill a write batch, so the contacts looked up for them
// must not be kept until one is stored: a file of invalid cards naming the
// contacts of a large book would otherwise hold the whole book in memory.
func TestImportDoesNotRetainLookupsOfRejectedCards(t *testing.T) {
	svc, _ := newTestService()
	fake := svc.store.Contacts.(*fakeContacts)
	note := strings.Repeat("x", 32<<10)
	var file strings.Builder
	const cards = 5*importBatchSize + 1
	for i := range cards {
		uid := fmt.Sprintf("big-%03d", i)
		fake.items[ckey(1, uid)] = store.Contact{AddressBookID: 1, UID: uid, ResourceName: uid, ETag: "e", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:Big\r\nNOTE:" + note + "\r\nEND:VCARD\r\n"}
		file.WriteString("BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nEND:VCARD\r\n")
	}
	lookups := &retainedLookups{ContactRepository: fake}
	svc.store.Contacts = lookups

	result, err := svc.ImportVCards(context.Background(), owner, 1, file.String())
	if err != nil || result.Imported != 0 || len(result.Skipped) != cards {
		t.Fatalf("ImportVCards = %d imported, %d skipped, %v; want every card skipped", result.Imported, len(result.Skipped), err)
	}
	if len(lookups.windows) != 6 {
		t.Errorf("the cards were decided from %d lookups, want one a batch", len(lookups.windows))
	}
	if lookups.maxLive != 0 {
		t.Errorf("%d windows of looked-up contacts outlived the cards they were looked up for, want none", lookups.maxLive)
	}
}

// heapLookups records, at each lookup, the live heap past base.
type heapLookups struct {
	store.ContactRepository
	base, last uint64
}

func (l *heapLookups) ListMetadataByUIDs(ctx context.Context, bookID int64, uids []string) ([]store.Contact, error) {
	l.last = liveHeap() - min(l.base, liveHeap())
	return l.ContactRepository.ListMetadataByUIDs(ctx, bookID, uids)
}

func liveHeap() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// An import holds the cards of the file it has yet to reach and those of the
// window it looks up, not a copy of every card it has passed, and its result
// holds the UIDs of the cards it skipped, not the cards.
func TestImportDoesNotRetainTheCardsItHasPassed(t *testing.T) {
	svc, _ := newTestService()
	lookups := &heapLookups{ContactRepository: svc.store.Contacts}
	svc.store.Contacts = lookups
	const cards = 10 * importBatchSize
	const cardSize = 32 << 10
	file := func() string {
		note := strings.Repeat("x", cardSize)
		var file strings.Builder
		for i := range cards {
			fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:big-%03d\r\nNOTE:%s\r\nEND:VCARD\r\n", i, note)
		}
		return file.String()
	}
	lookups.base = liveHeap()
	result, err := svc.ImportVCards(context.Background(), owner, 1, file())
	if err != nil || len(result.Skipped) != cards {
		t.Fatalf("ImportVCards = %d imported, %d skipped, %v; want every card skipped", result.Imported, len(result.Skipped), err)
	}
	const fileSize = cards * cardSize
	if lookups.last > fileSize/2 {
		t.Errorf("the import held %d bytes at its last lookup, want well under the %d bytes of the file", lookups.last, fileSize)
	}
	if held := liveHeap() - min(lookups.base, liveHeap()); held > fileSize/8 {
		t.Errorf("the result held %d bytes, want well under the %d bytes of the file", held, fileSize)
	}
	runtime.KeepAlive(result)
}
