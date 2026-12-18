package dav

import (
	"context"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// rebindingCollectionBackend refuses its first transfer as changed after
// running rebind, as a concurrent request committing between the handler's
// resolution and the store's check would, and records every transfer.
type rebindingCollectionBackend struct {
	rebind    func()
	transfers []store.CalendarCollectionTransfer
}

func (b *rebindingCollectionBackend) TransferCalendarCollection(_ context.Context, transfer store.CalendarCollectionTransfer) (*store.CalendarCollectionTransferResult, error) {
	b.transfers = append(b.transfers, transfer)
	if len(b.transfers) == 1 {
		b.rebind()
		return nil, store.ErrResourceStateChanged
	}
	return &store.CalendarCollectionTransferResult{Calendar: &store.Calendar{ID: transfer.SourceID, UserID: 1}}, nil
}

// A collection COPY or MOVE retried after the store reports changed state
// resolves its URLs again; once the source's or the destination's name binds
// another collection, it transfers neither on the first attempt's
// authorization and is refused with 409, as a retried DELETE is.
func TestCollectionTransferRetryRefusesReboundCollections(t *testing.T) {
	for _, method := range []string{"MOVE", "COPY"} {
		for _, test := range []struct {
			name        string
			destination string
			rebind      func(repo *fakeCalendarRepo)
		}{
			{"source", "/dav/calendars/Fresh/", func(repo *fakeCalendarRepo) {
				nameThreeCalendars(repo, "Gone", "Owner", "Target")
			}},
			{"destination", "/dav/calendars/Target/", func(repo *fakeCalendarRepo) {
				nameThreeCalendars(repo, "Owner", "Target", "Old")
			}},
		} {
			t.Run(method+"/"+test.name, func(t *testing.T) {
				h, _ := withdrawnLockServer()
				repo := h.store.Calendars.(*fakeCalendarRepo)
				repo.calendars[9] = &store.Calendar{ID: 9, UserID: 1}
				nameThreeCalendars(repo, "Owner", "Other", "Target")
				backend := &rebindingCollectionBackend{rebind: func() { test.rebind(repo) }}
				h.store.CalendarCollections = backend
				rr := withdrawnLockRequest(h, method, "/dav/calendars/Owner/", "", map[string]string{
					"Destination": test.destination,
					"Overwrite":   "T",
				})
				if rr.Code != http.StatusConflict {
					t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
				}
				if len(backend.transfers) != 1 {
					t.Fatalf("%d transfers, want only the first attempt's: %#v", len(backend.transfers), backend.transfers)
				}
			})
		}
	}
}

// nameThreeCalendars names calendars 5, 7 and 9, all user 1's own.
func nameThreeCalendars(repo *fakeCalendarRepo, name5, name7, name9 string) {
	repo.calendars[5].Name = name5
	repo.calendars[7].Name = name7
	repo.calendars[9].Name = name9
	repo.accessible = []store.CalendarAccess{{Calendar: *repo.calendars[5]}, {Calendar: *repo.calendars[7]}, {Calendar: *repo.calendars[9]}}
}

// An ACL whose If header's lock is withdrawn at every store check runs out of
// retries; like every other write that does, it answers 409 and writes
// nothing.
func TestACLExhaustedTokenWithdrawalRetriesAnswer409(t *testing.T) {
	setup := func() (*DavServer, *fakeLockRepo, string) {
		h, locks := withdrawnLockServer()
		token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
		locks.listByResourcesCalls = 0
		return h, locks, token
	}
	send := func(h *DavServer, token string) (int, string) {
		rr := withdrawnLockRequest(h, "ACL", "/dav/calendars/5/", grantReadACLBody, map[string]string{"If": "(<" + token + ">)"})
		return rr.Code, rr.Body.String()
	}
	h, locks, token := setup()
	if code, body := send(h, token); code != http.StatusOK {
		t.Fatalf("uncontended ACL = %d: %s", code, body)
	}
	perAttempt := locks.listByResourcesCalls

	h, locks, token = setup()
	h.store.Locks = &everyStoreCheckHidesLockRepo{fakeLockRepo: locks, token: token, every: perAttempt}
	if code, body := send(h, token); code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", code, body)
	}
	if len(h.store.ACLEntries.(*fakeACLRepo).entries) != 0 {
		t.Fatal("ACL written, want none")
	}
}
