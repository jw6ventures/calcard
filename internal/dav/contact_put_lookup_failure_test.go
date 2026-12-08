package dav

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// firstLookupFails fails the first GetByResourceName or GetByUID call it is
// named for and answers every later one, so a test can tell the handler's own
// lookup from the store's re-reads of the same rows.
type firstLookupFails struct {
	*fakeContactRepo
	byUID  bool
	failed bool
}

var errFirstLookup = errors.New("first lookup failed")

func (r *firstLookupFails) fail(byUID bool) bool {
	if r.byUID != byUID || r.failed {
		return false
	}
	r.failed = true
	return true
}

func (r *firstLookupFails) GetByResourceName(ctx context.Context, addressBookID int64, name string) (*store.Contact, error) {
	if r.fail(false) {
		return nil, errFirstLookup
	}
	return r.fakeContactRepo.GetByResourceName(ctx, addressBookID, name)
}

func (r *firstLookupFails) GetByUID(ctx context.Context, addressBookID int64, uid string) (*store.Contact, error) {
	if r.fail(true) {
		return nil, errFirstLookup
	}
	return r.fakeContactRepo.GetByUID(ctx, addressBookID, uid)
}

// A contact PUT whose own lookup of the target or of the UID fails answers
// 500 and writes nothing, even when every later read of the same rows would
// succeed: the write is never made on state the handler could not read.
func TestContactPutFailsClosedOnItsOwnLookupAlone(t *testing.T) {
	for _, byUID := range []bool{false, true} {
		contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := addressBookServer(0, nil)
		h.store.Contacts = &firstLookupFails{fakeContactRepo: contacts, byUID: byUID}
		rr := putResource(h, &store.User{ID: 1}, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice"), nil)
		if rr.Code != http.StatusInternalServerError {
			t.Errorf("byUID=%v: PUT = %d, want 500; body: %s", byUID, rr.Code, rr.Body.String())
		}
		if len(contacts.contacts) != 0 {
			t.Errorf("byUID=%v: PUT wrote after a failed lookup", byUID)
		}
	}
}
