package dav

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A collection write whose If header names /dav/calendars/5/x.txt, which the
// legacy member x answers while no member is called x.txt, held through a
// lock on calendar 5 that is withdrawn as a member x.txt is created, is
// retried. The retry evaluates the If header against the member the URL names
// now, x.txt: an alternative list only x.txt matches lets the write go ahead,
// and one only x matched no longer does, failing it with 412, the client's own
// condition.
const (
	ifOnXAlternativelyXTxt = `</dav/calendars/5/x.txt> (<%s>) (["x-txt-etag"])`
	ifOnXAlternativelyX    = `</dav/calendars/5/x.txt> (<%s>) (["x-etag"])`
)

func memberRebindingIf(format, token string) string {
	return fmt.Sprintf(format, token)
}

func TestMkcolRetryEvaluatesItsIfHeaderAgainstTheMemberAURLNowNames(t *testing.T) {
	for _, tc := range memberRebindingConditions {
		t.Run(tc.name, func(t *testing.T) {
			h, _, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
				addLegacyMemberX(h)
				token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
				send := func() int {
					return withdrawnLockRequest(h, "MKCOL", "/dav/addressbooks/New/", "", map[string]string{"If": memberRebindingIf(tc.format, token)}).Code
				}
				return send, bindExactMemberX(h, locks, token)
			})
			if code != tc.want {
				t.Fatalf("status = %d, want %d", code, tc.want)
			}
			created := false
			for _, book := range h.store.AddressBooks.(*fakeAddressBookRepo).books {
				created = created || book.Name == "New"
			}
			if created != (tc.want == http.StatusCreated) {
				t.Fatalf("address book New created = %v, want %v", created, tc.want == http.StatusCreated)
			}
		})
	}
}

// memberRebindingConditions are the If headers each retry is evaluated with
// and the answer each draws once x.txt names the new member.
var memberRebindingConditions = []struct {
	name   string
	format string
	want   int
}{
	{"a list the new member matches", ifOnXAlternativelyXTxt, http.StatusCreated},
	{"a list only the legacy member matched", ifOnXAlternativelyX, http.StatusPreconditionFailed},
}

func TestMkcalendarRetryEvaluatesItsIfHeaderAgainstTheMemberAURLNowNames(t *testing.T) {
	for _, tc := range memberRebindingConditions {
		t.Run(tc.name, func(t *testing.T) {
			h, locks := withdrawnLockServer()
			addLegacyMemberX(h)
			token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
			creator := h.store.CalendarState.(*fakeCalendarStateCreator)
			rebind := bindExactMemberX(h, locks, token)
			creator.beforeCreate = func() {
				creator.beforeCreate = nil
				rebind()
			}
			rr := withdrawnLockRequest(h, "MKCALENDAR", "/dav/calendars/NewCal/", "", map[string]string{"If": memberRebindingIf(tc.format, token)})
			if rr.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
			}
			if creator.beforeCreate != nil {
				t.Fatal("the store's check never ran")
			}
			created := false
			for _, cal := range h.store.Calendars.(*fakeCalendarRepo).calendars {
				created = created || (cal.Slug != nil && *cal.Slug == "newcal")
			}
			if created != (tc.want == http.StatusCreated) {
				t.Fatalf("calendar NewCal created = %v, want %v", created, tc.want == http.StatusCreated)
			}
		})
	}
}

// createdCollectionBackend refuses its first transfer as a withdrawn lock
// token after running rebind, and creates the destination on every later
// one, recording each.
type createdCollectionBackend struct {
	rebind    func()
	transfers []store.CalendarCollectionTransfer
}

func (b *createdCollectionBackend) TransferCalendarCollection(_ context.Context, transfer store.CalendarCollectionTransfer) (*store.CalendarCollectionTransferResult, error) {
	b.transfers = append(b.transfers, transfer)
	if len(b.transfers) == 1 {
		b.rebind()
		return nil, store.ErrLockTokenWithdrawn
	}
	return &store.CalendarCollectionTransferResult{Calendar: &store.Calendar{ID: 9, UserID: 1}, Created: true}, nil
}

func TestCalendarCollectionCopyRetryEvaluatesItsIfHeaderAgainstTheMemberAURLNowNames(t *testing.T) {
	for _, tc := range memberRebindingConditions {
		t.Run(tc.name, func(t *testing.T) {
			h, locks := withdrawnLockServer()
			addLegacyMemberX(h)
			token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
			backend := &createdCollectionBackend{rebind: bindExactMemberX(h, locks, token)}
			h.store.CalendarCollections = backend
			rr := withdrawnLockRequest(h, "COPY", "/dav/calendars/7/", "", map[string]string{
				"Destination": "/dav/calendars/Copy/",
				"Depth":       depthInfinity,
				"If":          memberRebindingIf(tc.format, token),
			})
			if rr.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
			}
			// The first transfer the store refused; a second is the retry
			// going ahead, which a failed condition stops before.
			if want := map[bool]int{true: 2, false: 1}[tc.want == http.StatusCreated]; len(backend.transfers) != want {
				t.Fatalf("transfers = %d, want %d", len(backend.transfers), want)
			}
		})
	}
}
