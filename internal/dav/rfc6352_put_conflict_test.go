package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// racedContactWriter answers every contact write with store.ErrConflict, as a
// store does when another writer took the UID between the handler's checks
// and the write. It stores holder first, when set, as that writer would have,
// and names it in the result when reported.
type racedContactWriter struct {
	contacts *fakeContactRepo
	holder   *store.Contact
	reported bool
	writes   int
}

func (w *racedContactWriter) PutContactObject(_ context.Context, _ store.ContactObjectWrite) (*store.ContactObjectWriteResult, error) {
	w.writes++
	if w.holder == nil {
		return nil, store.ErrConflict
	}
	w.contacts.contacts[w.contacts.key(w.holder.AddressBookID, w.holder.UID)] = w.holder
	if w.reported {
		return &store.ContactObjectWriteResult{Conflict: w.holder}, store.ErrConflict
	}
	return nil, store.ErrConflict
}

// racedContactServer serves address book 5 over a store whose contact writes
// race as writer describes.
func racedContactServer(writer *racedContactWriter) *DavServer {
	h := addressBookServer(0, nil)
	writer.contacts = h.store.Contacts.(*fakeContactRepo)
	h.store.ContactObjects = writer
	return h
}

// RFC 6352 §6.3.2.1: CARDDAV:no-uid-conflict SHOULD name the resource already
// holding the UID, which is never the Request-URI the write was refused at.
func TestContactPutStoreConflictNamesTheHolder(t *testing.T) {
	holder := &store.Contact{AddressBookID: 5, UID: "alice", ResourceName: "holder", RawVCard: buildVCard("3.0", "UID:alice", "FN:Holder")}
	for _, reported := range []bool{true, false} {
		h := racedContactServer(&racedContactWriter{holder: holder, reported: reported})
		rr := putResource(h, &store.User{ID: 1}, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice"), nil)
		assertCardDAVPreconditionStatus(t, rr, http.StatusConflict, "no-uid-conflict")
		body := rr.Body.String()
		if !strings.Contains(body, "<D:href>/dav/addressbooks/5/holder.vcf</D:href>") || strings.Contains(body, "alice.vcf") {
			t.Errorf("reported=%v: no-uid-conflict names %s, want the holder", reported, body)
		}
	}
}

// A store conflict naming no other resource left nothing holding the UID by
// the time it was read back, which is the state change a write retries on.
func TestContactPutStoreConflictWithoutAHolderIsRetried(t *testing.T) {
	writer := &racedContactWriter{}
	h := racedContactServer(writer)
	rr := putResource(h, &store.User{ID: 1}, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice"), nil)
	if rr.Code != http.StatusConflict || strings.Contains(rr.Body.String(), "no-uid-conflict") {
		t.Fatalf("PUT = %d %s, want a plain 409 once the retries are spent", rr.Code, rr.Body.String())
	}
	if writer.writes != maxResourceStateRetries+1 {
		t.Errorf("store saw %d writes, want %d", writer.writes, maxResourceStateRetries+1)
	}
}
