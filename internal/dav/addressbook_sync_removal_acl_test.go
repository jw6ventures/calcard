package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

const syncRemovalBookMembers = "/dav/addressbooks/3/"

// newSyncRemovalFixture is address book 3, owned by roundTripOwner, holding
// alice, with the tombstones of bob and secret. The book's ACL grants
// roundTripSharee read, which secret's own ACL denies it.
func newSyncRemovalFixture() (*DavServer, *pathRecordingACLRepo) {
	now := store.Now()
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		3: {ID: 3, UserID: roundTripOwner.ID, Name: "Contacts", CTag: 1, UpdatedAt: now},
	}}
	tombstones := &fakeDeletedResourceRepo{deleted: []store.DeletedResource{
		{ResourceType: "contact", CollectionID: 3, UID: "bob", ResourceName: "bob", DeletedAt: now},
		{ResourceType: "contact", CollectionID: 3, UID: "secret", ResourceName: "secret", DeletedAt: now},
	}}
	contacts := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {ID: 1, AddressBookID: 3, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "alice-etag", LastModified: now},
		},
		tombstones: tombstones,
	}
	acls := &pathRecordingACLRepo{fakeACLRepo: &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/addressbooks/3", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/addressbooks/3/secret", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
	}}}
	h := &DavServer{store: &store.Store{
		AddressBooks:     books,
		Contacts:         contacts,
		DeletedResources: tombstones,
		ACLEntries:       acls,
	}}
	return h, acls
}

// syncRemovalMemberReads counts the batched ACL reads naming a member of
// address book 3.
func syncRemovalMemberReads(acls *pathRecordingACLRepo) int {
	n := 0
	for _, paths := range acls.batches {
		if slices.ContainsFunc(paths, func(p string) bool { return strings.HasPrefix(p, syncRemovalBookMembers) }) {
			n++
		}
	}
	return n
}

func syncRemovalBody() string {
	return `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("card", 3, store.Now().Add(-time.Hour)) +
		`</D:sync-token><D:sync-level>1</D:sync-level><D:prop><D:getetag/></D:prop></D:sync-collection>`
}

// The owner holds read on every addressable member, so reporting the
// removals of its address book since a token reads none of their ACLs, even
// a tombstone whose ACL would deny someone else.
func TestOwnerAddressBookSyncRemovalsReadNoMemberACLs(t *testing.T) {
	h, acls := newSyncRemovalFixture()
	rr := serveDirectAs(h, roundTripOwner, "REPORT", syncRemovalBookMembers, "1", syncRemovalBody())

	decodeMultistatus(t, rr).assertHrefs(t,
		"/dav/addressbooks/3/alice.vcf", "/dav/addressbooks/3/bob.vcf", "/dav/addressbooks/3/secret.vcf", syncRemovalBookMembers)
	if n := syncRemovalMemberReads(acls); n != 0 || acls.listByResourceCalls != 0 {
		t.Errorf("owner sync read member ACLs: batched=%d single=%d, want none; batches: %v", n, acls.listByResourceCalls, acls.batches)
	}
}

// A sharee's removals are still decided by the members' own ACLs: the
// tombstone of secret, whose ACL denies it read, refuses the token rather
// than being reported or silently dropped.
func TestShareeAddressBookSyncRemovalsStillReadMemberACLs(t *testing.T) {
	h, acls := newSyncRemovalFixture()
	rr := serveDirectAs(h, roundTripSharee, "REPORT", syncRemovalBookMembers, "1", syncRemovalBody())

	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "valid-sync-token") {
		t.Fatalf("sharee sync over a denied tombstone = %d, want 403 DAV:valid-sync-token; body: %s", rr.Code, rr.Body.String())
	}
	if syncRemovalMemberReads(acls) == 0 {
		t.Errorf("sharee sync read no member ACLs; batches: %v", acls.batches)
	}
}
