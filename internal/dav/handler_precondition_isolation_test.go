package dav

import (
	"context"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// recordingObjectBackend stands in for the store's atomic writers without
// re-checking anything: it counts the writes it is handed and answers each
// with err, or with success when err is nil. A test using it shows what the
// handler decides by itself.
type recordingObjectBackend struct {
	err    error
	writes int
}

func (b *recordingObjectBackend) PutCalendarObject(_ context.Context, write store.CalendarObjectWrite) (*store.CalendarObjectWriteResult, error) {
	b.writes++
	if b.err != nil {
		return nil, b.err
	}
	return &store.CalendarObjectWriteResult{Event: &store.Event{CalendarID: write.CalendarID, UID: write.UID, ResourceName: write.ResourceName, RawICAL: write.RawICAL, ETag: write.ETag}}, nil
}

func (b *recordingObjectBackend) PutContactObject(_ context.Context, write store.ContactObjectWrite) (*store.ContactObjectWriteResult, error) {
	b.writes++
	if b.err != nil {
		return nil, b.err
	}
	return &store.ContactObjectWriteResult{Contact: &store.Contact{AddressBookID: write.AddressBookID, UID: write.UID, ResourceName: write.ResourceName, RawVCard: write.RawVCard, ETag: write.ETag}}, nil
}

func (b *recordingObjectBackend) TransferCalendarObject(_ context.Context, _ store.CalendarObjectTransfer) (*store.CalendarObjectTransferResult, error) {
	b.writes++
	if b.err != nil {
		return nil, b.err
	}
	return &store.CalendarObjectTransferResult{}, nil
}

// withRecordingBackend routes the fixture's PUTs and calendar transfers to a
// recordingObjectBackend answering err.
func (f *conditionalFixture) withRecordingBackend(err error) *recordingObjectBackend {
	backend := &recordingObjectBackend{err: err}
	f.h.store.CalendarObjects = backend
	f.h.store.ContactObjects = backend
	f.h.store.CalendarTransfers = backend
	return backend
}

// A PUT whose preconditions fail is refused by the handler before the store
// is asked to write, whether or not the store would check them again.
func TestPutRefusesAFailedPreconditionBeforeTheStoreWrites(t *testing.T) {
	for _, d := range conditionalDomains {
		for _, header := range []map[string]string{{"If-Match": `"stale"`}, {"If-None-Match": "*"}, {"If": `(["stale"])`}} {
			t.Run(d.name+"/"+headerName(header), func(t *testing.T) {
				f := newConditionalFixture()
				backend := f.withRecordingBackend(nil)
				rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(header))
				if rr.Code != http.StatusPreconditionFailed || backend.writes != 0 {
					t.Fatalf("PUT = %d after %d store writes, want 412 and none: %s", rr.Code, backend.writes, rr.Body.String())
				}
			})
		}
	}
}

// The store re-checks a PUT's conditional headers inside its transaction; a
// precondition that held for the handler and failed there is still 412.
func TestPutAnswersTheStoresPreconditionFailureWith412(t *testing.T) {
	for _, d := range conditionalDomains {
		t.Run(d.name, func(t *testing.T) {
			f := newConditionalFixture()
			backend := f.withRecordingBackend(store.ErrPreconditionFailed)
			rr := f.serve(http.MethodPut, d.member("event"), d.changed(), d.withContentType(map[string]string{"If-Match": `"e1"`}))
			if rr.Code != http.StatusPreconditionFailed || backend.writes != 1 {
				t.Fatalf("PUT = %d after %d store writes, want 412 after one: %s", rr.Code, backend.writes, rr.Body.String())
			}
		})
	}
}

// A MOVE of a source locked by a lock whose token it does not submit is
// refused with 423 by the handler before the store is asked to move it, and a
// lock conflict the store reports is 423 too.
func TestMoveAnswersEachSourceLockRefusalWith423(t *testing.T) {
	const source, destination = "/dav/calendars/5/event.ics", "/dav/calendars/7/event.ics"
	t.Run("handler", func(t *testing.T) {
		f := newConditionalFixture(heldLock("opaquelocktoken:source", "/dav/calendars/5/event", "0"))
		backend := f.withRecordingBackend(nil)
		rr := f.serve("MOVE", source, "", map[string]string{"Destination": destination})
		if rr.Code != http.StatusLocked || backend.writes != 0 {
			t.Fatalf("MOVE = %d after %d store transfers, want 423 and none: %s", rr.Code, backend.writes, rr.Body.String())
		}
	})
	t.Run("store", func(t *testing.T) {
		f := newConditionalFixture()
		backend := f.withRecordingBackend(store.ErrLockConflict)
		rr := f.serve("MOVE", source, "", map[string]string{"Destination": destination})
		if rr.Code != http.StatusLocked || backend.writes != 1 {
			t.Fatalf("MOVE = %d after %d store transfers, want 423 after one: %s", rr.Code, backend.writes, rr.Body.String())
		}
	})
}

func headerName(header map[string]string) string {
	for key := range header {
		return key
	}
	return ""
}
