package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// uidBodyReadingContacts is fakeContactRepo counting the reads of a contact
// by its UID that return the contact's body.
type uidBodyReadingContacts struct {
	*fakeContactRepo
	uidBodyReads int
}

func (r *uidBodyReadingContacts) GetByUID(ctx context.Context, addressBookID int64, uid string) (*store.Contact, error) {
	r.uidBodyReads++
	return r.fakeContactRepo.GetByUID(ctx, addressBookID, uid)
}

// uidTakenContactWriter refuses every write with store.ErrConflict and no
// conflicting contact named, as the store does when another write took the
// UID while this one ran, after storing that other contact as holder.
type uidTakenContactWriter struct {
	contacts *fakeContactRepo
	holder   store.Contact
}

func (w *uidTakenContactWriter) PutContactObject(ctx context.Context, _ store.ContactObjectWrite) (*store.ContactObjectWriteResult, error) {
	if _, err := w.contacts.Upsert(ctx, w.holder); err != nil {
		return nil, err
	}
	return nil, store.ErrConflict
}

// A contact PUT finds the contact holding its UID, before its write and again
// after the store refuses the write because another write took the UID, by
// that contact's name alone, without reading its body, and reports it in its
// CARDDAV:no-uid-conflict.
func TestContactPutFindsTheUIDHolderWithoutItsBody(t *testing.T) {
	user := &store.User{ID: 1}
	holder := store.Contact{ID: 9, AddressBookID: 5, UID: "alice", ResourceName: "holder", RawVCard: buildVCard("3.0", "UID:alice", "FN:Holder"), ETag: "h", LastModified: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	for _, tc := range []struct {
		name  string
		setup func(contacts *fakeContactRepo) store.ContactObjectWriter
	}{
		{
			name: "held before the write",
			setup: func(contacts *fakeContactRepo) store.ContactObjectWriter {
				stored := holder
				contacts.contacts["5:alice"] = &stored
				return &recordingContactObjectWriter{}
			},
		},
		{
			name: "taken while the write ran",
			setup: func(contacts *fakeContactRepo) store.ContactObjectWriter {
				return &uidTakenContactWriter{contacts: contacts, holder: holder}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
			repo := &uidBodyReadingContacts{fakeContactRepo: contacts}
			h := &DavServer{store: &store.Store{
				AddressBooks:   twoAddressBooks("Contacts", "Archive", time.Time{}),
				Contacts:       repo,
				ContactObjects: tc.setup(contacts),
			}}
			rr := putResource(h, user, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice"), nil)
			if rr.Code != http.StatusConflict || !strings.Contains(rr.Body.String(), "no-uid-conflict") || !strings.Contains(rr.Body.String(), "/dav/addressbooks/5/holder.vcf") {
				t.Fatalf("PUT = %d %s, want 409 naming the holder", rr.Code, rr.Body.String())
			}
			if repo.uidBodyReads != 0 {
				t.Errorf("PUT read the UID's holder with its body %d times, want 0", repo.uidBodyReads)
			}
		})
	}
}
