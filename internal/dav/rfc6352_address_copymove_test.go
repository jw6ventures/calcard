package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// cardRef names an address object by address book and resource name; a
// non-empty uid also requires the stored contact to carry that UID.
type cardRef struct {
	book int64
	name string
	uid  string
}

// cardTransferCase is one COPY or MOVE of /dav/addressbooks/5/<source>.vcf
// between address books 5 and 6.
type cardTransferCase struct {
	name     string
	method   string
	books    *fakeAddressBookRepo
	contacts map[string]*store.Contact
	locks    *fakeLockRepo // nil leaves the store without a lock repository
	source   string
	header   map[string]string
	why      string

	wantStatus       int
	wantPrecondition string
	wantStored       []cardRef
	wantGone         []cardRef
}

func (tc cardTransferCase) check(t *testing.T) {
	t.Helper()
	contacts := &fakeContactRepo{contacts: tc.contacts}
	st := &store.Store{AddressBooks: tc.books, Contacts: contacts}
	if tc.locks != nil {
		st.Locks = tc.locks
	}
	h := &DavServer{store: st}
	rr := serveDirect(copyMoveHandler(h, tc.method), &store.User{ID: 1}, newDAVRequest(tc.method, "/dav/addressbooks/5/"+tc.source, nil, tc.header))

	if rr.Code != tc.wantStatus {
		t.Fatalf("%s: got %d, want %d: %s", tc.why, rr.Code, tc.wantStatus, rr.Body.String())
	}
	if tc.wantPrecondition != "" {
		assertCardDAVErrorBody(t, rr.Body.String(), tc.wantPrecondition)
	}
	assertCardsStored(t, tc.why, contacts, tc.wantStored)
	assertCardsGone(t, tc.why, contacts, tc.wantGone)
}

func assertCardsStored(t *testing.T, why string, contacts *fakeContactRepo, refs []cardRef) {
	t.Helper()
	for _, ref := range refs {
		c, _ := contacts.GetByResourceName(context.Background(), ref.book, ref.name)
		if c == nil || (ref.uid != "" && c.UID != ref.uid) {
			t.Errorf("%s: want %s in address book %d (UID %q), got %#v", why, ref.name, ref.book, ref.uid, c)
		}
	}
}

func assertCardsGone(t *testing.T, why string, contacts *fakeContactRepo, refs []cardRef) {
	t.Helper()
	for _, ref := range refs {
		if c, _ := contacts.GetByResourceName(context.Background(), ref.book, ref.name); c != nil {
			t.Errorf("%s: want no %s in address book %d, got %#v", why, ref.name, ref.book, c)
		}
	}
}

func runCardTransfers(t *testing.T, cases []cardTransferCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, tc.check)
	}
}

func TestRFC6352_AddressObjectCopyMove(t *testing.T) {
	first := func() map[string]*store.Contact {
		return map[string]*store.Contact{
			"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:First Contact"), ETag: "etag-1"},
		}
	}
	oversized := func() map[string]*store.Contact {
		return map[string]*store.Contact{
			"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:"+strings.Repeat("A", int(maxDAVBodyBytes))), ETag: "etag-1"},
		}
	}
	const renamed = "https://example.com/dav/addressbooks/6/renamed.vcf"
	noOverwrite := map[string]string{"Destination": renamed, "Overwrite": "F"}
	uidConflict := first()
	uidConflict["6:shared-uid"] = &store.Contact{AddressBookID: 6, UID: "shared-uid", ResourceName: "existing", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:Existing Contact"), ETag: "etag-2"}

	runCardTransfers(t, []cardTransferCase{
		{
			name:       "Section6_3_2_1_COPYPreservesUIDAndUsesDestinationResourceName",
			method:     "COPY",
			books:      twoAddressBooks("Source", "Destination", time.Time{}),
			contacts:   first(),
			source:     "first.vcf",
			header:     noOverwrite,
			why:        "RFC 6352 Section 6.3.2.1: COPY to a new destination href preserves the UID under the destination resource name",
			wantStatus: http.StatusCreated,
			wantStored: []cardRef{{book: 6, name: "renamed", uid: "shared-uid"}},
		},
		{
			name:             "Section6_3_2_1_COPYRejectsDestinationUIDConflicts",
			method:           "COPY",
			books:            twoAddressBooks("Source", "Destination", time.Time{}),
			contacts:         uidConflict,
			source:           "first.vcf",
			header:           noOverwrite,
			why:              "RFC 6352 Section 6.3.2.1: COPY onto a UID the destination already holds fails with no-uid-conflict",
			wantStatus:       http.StatusConflict,
			wantPrecondition: "no-uid-conflict",
		},
		{
			name:       "Section6_3_2_1_MOVEPreservesUIDAndUsesDestinationResourceName",
			method:     "MOVE",
			books:      twoAddressBooks("Source", "Destination", time.Time{}),
			contacts:   first(),
			source:     "first.vcf",
			header:     noOverwrite,
			why:        "RFC 6352 Section 6.3.2.1: MOVE rebinds the UID to the destination resource name and removes the source href",
			wantStatus: http.StatusCreated,
			wantStored: []cardRef{{book: 6, name: "renamed", uid: "shared-uid"}},
			wantGone:   []cardRef{{book: 5, name: "first"}},
		},
		{
			name:             "Section6_3_2_1_COPYRejectsResourcesExceedingMaxResourceSize",
			method:           "COPY",
			books:            twoAddressBooks("Source", "Destination", time.Time{}),
			contacts:         oversized(),
			source:           "first.vcf",
			header:           map[string]string{"Destination": renamed},
			why:              "RFC 6352 Section 6.3.2.1: COPY exceeding max-resource-size must return 413",
			wantStatus:       http.StatusRequestEntityTooLarge,
			wantPrecondition: "max-resource-size",
		},
		{
			name:             "Section6_3_2_1_MOVERejectsResourcesExceedingMaxResourceSize",
			method:           "MOVE",
			books:            twoAddressBooks("Source", "Destination", time.Time{}),
			contacts:         oversized(),
			source:           "first.vcf",
			header:           map[string]string{"Destination": renamed},
			why:              "RFC 6352 Section 6.3.2.1: MOVE exceeding max-resource-size must return 413",
			wantStatus:       http.StatusRequestEntityTooLarge,
			wantPrecondition: "max-resource-size",
		},
	})
}

func TestRFC6352_CopyMoveIntegration(t *testing.T) {
	now := store.Now()
	aliceVCard := buildVCard("3.0", "UID:alice", "FN:Alice")

	runCardTransfers(t, []cardTransferCase{
		{
			name:   "CopyContactToAnotherAddressBook",
			method: "COPY",
			books:  twoAddressBooks("Personal", "Work", now),
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
			},
			locks:      &fakeLockRepo{},
			source:     "alice.vcf",
			header:     map[string]string{"Destination": "/dav/addressbooks/6/alice.vcf"},
			why:        "RFC 4918 Section 9.8: COPY to a new resource returns 201, keeps the source and creates the destination",
			wantStatus: http.StatusCreated,
			wantStored: []cardRef{{book: 5, name: "alice"}, {book: 6, name: "alice"}},
		},
		{
			name:   "MoveContactToAnotherAddressBook",
			method: "MOVE",
			books:  twoAddressBooks("Personal", "Work", now),
			contacts: map[string]*store.Contact{
				"5:bob": {AddressBookID: 5, UID: "bob", ResourceName: "bob", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
			},
			locks:      &fakeLockRepo{},
			source:     "bob.vcf",
			header:     map[string]string{"Destination": "/dav/addressbooks/6/bob.vcf"},
			why:        "RFC 4918 Section 9.9: MOVE to a new resource returns 201, removes the source and creates the destination",
			wantStatus: http.StatusCreated,
			wantStored: []cardRef{{book: 6, name: "bob"}},
			wantGone:   []cardRef{{book: 5, name: "bob"}},
		},
		{
			name:   "CopyOverwriteFalseFailsIfDestExists",
			method: "COPY",
			books:  twoAddressBooks("Personal", "Work", now),
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
				"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a2", LastModified: now},
			},
			locks:      &fakeLockRepo{},
			source:     "alice.vcf",
			header:     map[string]string{"Destination": "/dav/addressbooks/6/alice.vcf", "Overwrite": "F"},
			why:        "RFC 4918 Section 9.8: COPY with Overwrite:F to existing resource MUST return 412",
			wantStatus: http.StatusPreconditionFailed,
		},
		{
			name:   "MoveLockedSourceReturns423",
			method: "MOVE",
			books:  twoAddressBooks("Personal", "Work", now),
			contacts: map[string]*store.Contact{
				"5:carol": {AddressBookID: 5, UID: "carol", ResourceName: "carol", RawVCard: buildVCard("3.0", "UID:carol", "FN:Carol"), ETag: "etag-c", LastModified: now},
			},
			locks: &fakeLockRepo{locks: map[string]*store.Lock{
				"tok-src": {Token: "tok-src", ResourcePath: "/dav/addressbooks/5/carol", UserID: 1, LockScope: "exclusive", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)},
			}},
			source:     "carol.vcf",
			header:     map[string]string{"Destination": "/dav/addressbooks/6/carol.vcf"},
			why:        "RFC 4918 Section 9.9: MOVE on a locked source without lock token MUST return 423",
			wantStatus: http.StatusLocked,
		},
	})
}
