package dav

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

type fakeLockRepo struct {
	locks                map[string]*store.Lock
	listByResourcesErr   error
	listByResourcesCalls int
	getByTokenCalls      int
	getByTokenErr        error
	moveResourcePathErr  error
	refreshErr           error
	// calls counts every call to any of the repository's methods.
	calls int
	// clock is the database's clock, which judges expiry as PostgreSQL's does
	// for the store; nil is this process's. Tests skew it to check the server
	// never second-guesses a lock the repository reads as active.
	clock func() time.Time
}

func (f *fakeLockRepo) now() time.Time {
	if f.clock != nil {
		return f.clock()
	}
	return time.Now()
}

func (f *fakeLockRepo) Create(ctx context.Context, lock store.Lock) (*store.Lock, error) {
	f.calls++
	if f.locks == nil {
		f.locks = map[string]*store.Lock{}
	}
	// Simulate conflict checking (mirrors postgres lockRepo.Create behavior).
	now := f.now()
	for _, existing := range f.locks {
		if !locksOverlap(*existing, lock) || !lockActive(existing, now) {
			continue
		}
		if existing.LockScope == "exclusive" || lock.LockScope == "exclusive" {
			return nil, store.ErrLockConflict
		}
	}
	copy := lock
	if copy.ExpiresAt.IsZero() {
		// As the store's COALESCE(expires_at, clock_timestamp() + timeout).
		copy.ExpiresAt = now.Add(time.Duration(copy.TimeoutSeconds) * time.Second)
	}
	f.locks[lock.Token] = &copy
	return &copy, nil
}

func (f *fakeLockRepo) GetByToken(ctx context.Context, token string) (*store.Lock, error) {
	f.calls++
	f.getByTokenCalls++
	if f.getByTokenErr != nil {
		return nil, f.getByTokenErr
	}
	if lock, ok := f.locks[token]; ok && lockActive(lock, f.now()) {
		copy := *lock
		copy.OwnerInfo = ""
		return &copy, nil
	}
	return nil, nil
}

func (f *fakeLockRepo) ListByResource(ctx context.Context, resourcePath string) ([]store.Lock, error) {
	f.calls++
	return withoutOwners(f.activeLocks(func(lock *store.Lock) bool { return lock.ResourcePath == resourcePath })), nil
}

// withoutOwners drops what the store's enforcement lookups do not read.
func withoutOwners(locks []store.Lock) []store.Lock {
	for i := range locks {
		locks[i].OwnerInfo = ""
	}
	return locks
}

func (f *fakeLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	locks, err := f.ListByResourcesWithOwners(ctx, paths)
	return withoutOwners(locks), err
}

func (f *fakeLockRepo) ListByResourcesWithOwners(ctx context.Context, paths []string) ([]store.Lock, error) {
	f.calls++
	f.listByResourcesCalls++
	if f.listByResourcesErr != nil {
		return nil, f.listByResourcesErr
	}
	pathSet := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		pathSet[p] = struct{}{}
	}
	return f.activeLocks(func(lock *store.Lock) bool {
		_, ok := pathSet[lock.ResourcePath]
		return ok
	}), nil
}

// locksOverlap reports whether two locks cover a common resource: they lock
// the same path, or one is a depth-infinity lock on an ancestor of the other.
func locksOverlap(a, b store.Lock) bool {
	return a.ResourcePath == b.ResourcePath || depthInfinityCovers(a, b.ResourcePath) || depthInfinityCovers(b, a.ResourcePath)
}

func depthInfinityCovers(lock store.Lock, path string) bool {
	return lock.Depth == "infinity" && containsPath(path, lock.ResourcePath)
}

func containsPath(path, parent string) bool {
	if path == parent {
		return true
	}
	parent = strings.TrimSuffix(parent, "/")
	if parent == "" {
		return false
	}
	return strings.HasPrefix(path, parent+"/")
}

func (f *fakeLockRepo) ListByResourcePrefix(ctx context.Context, prefix string) ([]store.Lock, error) {
	f.calls++
	return withoutOwners(f.activeLocks(func(lock *store.Lock) bool { return strings.HasPrefix(lock.ResourcePath, prefix) })), nil
}

func (f *fakeLockRepo) ListByResourcePrefixes(ctx context.Context, prefixes []string) ([]store.Lock, error) {
	f.calls++
	return withoutOwners(f.activeLocks(func(lock *store.Lock) bool {
		return slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(lock.ResourcePath, prefix) })
	})), nil
}

// activeLocks copies the unexpired locks match selects. Like the store's
// lookups, it leaves out a lock whose expiry has passed but which no cleanup
// has deleted yet.
func (f *fakeLockRepo) activeLocks(match func(*store.Lock) bool) []store.Lock {
	now := f.now()
	var result []store.Lock
	for _, lock := range f.locks {
		if match(lock) && lockActive(lock, now) {
			result = append(result, *lock)
		}
	}
	return result
}

// lockActive mirrors the store's expires_at > NOW() predicate.
func lockActive(lock *store.Lock, now time.Time) bool {
	return lock.ExpiresAt.After(now)
}

func (f *fakeLockRepo) MoveResourcePath(ctx context.Context, fromPath, toPath string) error {
	f.calls++
	if f.moveResourcePathErr != nil {
		return f.moveResourcePathErr
	}
	if fromPath == toPath {
		return nil
	}
	now := f.now()
	f.deleteActiveAt(toPath, now)
	for _, lock := range f.locks {
		if lock.ResourcePath == fromPath && lockActive(lock, now) {
			lock.ResourcePath = toPath
		}
	}
	return nil
}

func (f *fakeLockRepo) deleteActiveAt(resourcePath string, now time.Time) {
	for token, lock := range f.locks {
		if lock.ResourcePath == resourcePath && lockActive(lock, now) {
			delete(f.locks, token)
		}
	}
}

func (f *fakeLockRepo) DeleteByResourcePath(ctx context.Context, resourcePath string) error {
	f.calls++
	for token, lock := range f.locks {
		if lock.ResourcePath == resourcePath {
			delete(f.locks, token)
		}
	}
	return nil
}

func (f *fakeLockRepo) Delete(ctx context.Context, token string) error {
	f.calls++
	delete(f.locks, token)
	return nil
}

// DeleteExpired removes the locks whose expiry is strictly past, as the
// store's expires_at < NOW() does; a lock expiring this instant is already
// ignored by every lookup but survives the sweep.
func (f *fakeLockRepo) DeleteExpired(ctx context.Context) (int64, error) {
	f.calls++
	now := f.now()
	var deleted int64
	for token, lock := range f.locks {
		if lock.ExpiresAt.Before(now) {
			delete(f.locks, token)
			deleted++
		}
	}
	return deleted, nil
}

func (f *fakeLockRepo) Refresh(ctx context.Context, token string, newTimeout int, newExpiry time.Time) (*store.Lock, error) {
	f.calls++
	if f.refreshErr != nil {
		return nil, f.refreshErr
	}
	lock, ok := f.locks[token]
	now := f.now()
	if !ok || !lockActive(lock, now) {
		return nil, store.ErrNotFound
	}
	if newExpiry.IsZero() {
		newExpiry = now.Add(time.Duration(newTimeout) * time.Second)
	}
	lock.TimeoutSeconds = newTimeout
	lock.ExpiresAt = newExpiry
	copy := *lock
	return &copy, nil
}
