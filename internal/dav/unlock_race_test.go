package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// vanishingLockRepo removes token's lock right after the first lookup of it
// returns it, as an UNLOCK that wins the race for the same lock does.
type vanishingLockRepo struct {
	*fakeLockRepo
	token string
	found bool
}

func (r *vanishingLockRepo) GetByToken(ctx context.Context, token string) (*store.Lock, error) {
	lock, err := r.fakeLockRepo.GetByToken(ctx, token)
	if lock != nil && token == r.token && !r.found {
		r.found = true
		delete(r.locks, token)
	}
	return lock, err
}

// withdrawingLockRepo shows token's lock to every lookup but the one that
// follows each second GetByToken of an UNLOCK attempt, which is the store's
// own check: every attempt finds its If header holding and the token
// withdrawn when it commits.
type withdrawingLockRepo struct {
	*fakeLockRepo
	held           string
	getByToken     int
	hideNextLookup bool
}

func (r *withdrawingLockRepo) GetByToken(ctx context.Context, token string) (*store.Lock, error) {
	r.getByToken++
	r.hideNextLookup = r.getByToken%2 == 0
	return r.fakeLockRepo.GetByToken(ctx, token)
}

func (r *withdrawingLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	locks, err := r.fakeLockRepo.ListByResources(ctx, paths)
	if !r.hideNextLookup {
		return locks, err
	}
	r.hideNextLookup = false
	visible := locks[:0]
	for _, lock := range locks {
		if lock.Token != r.held {
			visible = append(visible, lock)
		}
	}
	return visible, err
}

// RFC 4918 §9.11.1 answers an UNLOCK whose token names no lock 409. Of two
// UNLOCKs that both found the lock, the one that finds it gone when it comes
// to remove it removed nothing, and answers so rather than 204.
func TestUnlockOfALockRemovedAfterItWasFoundAnswers409(t *testing.T) {
	h, locks := withdrawnLockServer()
	token := lockFor(t, h, "/dav/calendars/5/event.ics", "0", exclusiveWriteLockBody)
	h.store.Locks = &vanishingLockRepo{fakeLockRepo: locks, token: token}

	rr := withdrawnLockRequest(h, "UNLOCK", "/dav/calendars/5/event.ics", "", map[string]string{"Lock-Token": "<" + token + ">"})
	if rr.Code != http.StatusConflict || !strings.Contains(rr.Body.String(), conditionLockTokenMatchesRequestURI) {
		t.Fatalf("UNLOCK = %d: %s; want 409 %s", rr.Code, rr.Body.String(), conditionLockTokenMatchesRequestURI)
	}
}

// An UNLOCK whose If header holds through a lock that is withdrawn before
// every commit runs out of retries; it answers 409, as another write method
// out of retries does, rather than reporting a server failure.
func TestUnlockOutOfRetriesForAWithdrawnTokenAnswers409(t *testing.T) {
	h, locks := withdrawnLockServer()
	unlocked := lockFor(t, h, "/dav/calendars/5/event.ics", "0", sharedWriteLockBody)
	held := lockFor(t, h, "/dav/calendars/5/event.ics", "0", sharedWriteLockBody)
	h.store.Locks = &withdrawingLockRepo{fakeLockRepo: locks, held: held}

	rr := withdrawnLockRequest(h, "UNLOCK", "/dav/calendars/5/event.ics", "", map[string]string{
		"If": "(<" + held + ">)", "Lock-Token": "<" + unlocked + ">",
	})
	if rr.Code != http.StatusConflict {
		t.Fatalf("UNLOCK = %d: %s; want 409", rr.Code, rr.Body.String())
	}
	if _, ok := locks.locks[unlocked]; !ok {
		t.Fatal("the lock was removed although the If header's token was withdrawn")
	}
}
