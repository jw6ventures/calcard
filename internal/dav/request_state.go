package dav

import (
	"context"
	"sync"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

type davRequestState struct {
	aclEntries *aclEntryCache

	mu                    sync.Mutex
	lockIndex             *lockBatchIndex
	collectionResolutions map[collectionResolutionKey]collectionResolutionResult
	calendars             map[int64]*store.Calendar
	addressBooks          map[int64]*store.AddressBook
	calendarAccess        map[calendarAccessKey]*store.CalendarAccess
	primaryTarget         *davTarget
	ifHeader              *ifHeaderState
	memberNames           map[memberNameCacheKey]string
	// work is the recurrence and observance budget shared by every
	// evaluation and reading that answers this request, created the first
	// time one is asked for and kept for the rest of the request.
	work *ical.RequestWork
}

// calendarAccessKey names one store-side resolution of a user's access to a
// calendar, which depends on nothing else.
type calendarAccessKey struct {
	calendarID int64
	userID     int64
}

type collectionResolutionKey struct {
	userID  int64
	prefix  string
	segment string
}

type collectionResolutionResult struct {
	id  int64
	ok  bool
	err error
}

type davRequestStateKeyType struct{}

var davRequestStateKey = davRequestStateKeyType{}

func withDAVRequestState(ctx context.Context) context.Context {
	if davRequestStateFromContext(ctx) != nil {
		return ctx
	}
	return context.WithValue(ctx, davRequestStateKey, &davRequestState{
		aclEntries:            newACLEntryCache(),
		collectionResolutions: make(map[collectionResolutionKey]collectionResolutionResult),
		calendars:             make(map[int64]*store.Calendar),
		addressBooks:          make(map[int64]*store.AddressBook),
		calendarAccess:        make(map[calendarAccessKey]*store.CalendarAccess),
		memberNames:           make(map[memberNameCacheKey]string),
	})
}

// memberName is the stored name a member segment resolved to earlier in the request.
func (s *davRequestState) memberName(key memberNameCacheKey) (string, bool) {
	if s == nil {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name, ok := s.memberNames[key]
	return name, ok
}

func (s *davRequestState) putMemberName(key memberNameCacheKey, name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.memberNames[key] = name
}

// clearMemberNames drops the member-name resolutions; only
// invalidateRequestResolution does, not invalidateDAVRequestState.
func (s *davRequestState) clearMemberNames() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.memberNames)
}

func (s *davRequestState) calendar(id int64) (*store.Calendar, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	calendar, ok := s.calendars[id]
	return calendar, ok
}

func (s *davRequestState) putCalendar(calendar *store.Calendar) {
	if s == nil || calendar == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := *calendar
	s.calendars[calendar.ID] = &stored
}

// memoizedCalendarAccess returns the memoized resolution for key; a nil access
// with ok set records that the user has none.
func (s *davRequestState) memoizedCalendarAccess(key calendarAccessKey) (*store.CalendarAccess, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	access, ok := s.calendarAccess[key]
	if access == nil {
		return nil, ok
	}
	stored := *access
	return &stored, ok
}

func (s *davRequestState) memoizeCalendarAccess(key calendarAccessKey, access *store.CalendarAccess) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if access == nil {
		s.calendarAccess[key] = nil
		return
	}
	stored := *access
	s.calendarAccess[key] = &stored
}

func (s *davRequestState) addressBook(id int64) (*store.AddressBook, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	book, ok := s.addressBooks[id]
	return book, ok
}

func (s *davRequestState) putAddressBook(book *store.AddressBook) {
	if s == nil || book == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := *book
	s.addressBooks[book.ID] = &stored
}

func davRequestStateFromContext(ctx context.Context) *davRequestState {
	state, _ := ctx.Value(davRequestStateKey).(*davRequestState)
	return state
}

func (s *davRequestState) setLockIndex(index *lockBatchIndex) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lockIndex = index
}

func (s *davRequestState) currentLockIndex() *lockBatchIndex {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lockIndex
}

func (s *davRequestState) collectionResolution(key collectionResolutionKey) (collectionResolutionResult, bool) {
	if s == nil {
		return collectionResolutionResult{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, ok := s.collectionResolutions[key]
	return result, ok
}

func (s *davRequestState) putCollectionResolution(key collectionResolutionKey, result collectionResolutionResult) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.collectionResolutions[key] = result
}

func (s *davRequestState) invalidateCollectionResolutions() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.collectionResolutions = make(map[collectionResolutionKey]collectionResolutionResult)
}

// parsedIfHeader returns the request's If header as parseIfHeader read it, or
// nil before it has. The header does not change during a request, so this
// survives invalidateDAVRequestState.
func (s *davRequestState) parsedIfHeader() *ifHeaderState {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ifHeader
}

func (s *davRequestState) setParsedIfHeader(state *ifHeaderState) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ifHeader = state
}

func (s *davRequestState) setPrimaryDAVTarget(target davTarget) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := target
	s.primaryTarget = &stored
}

func (s *davRequestState) primaryDAVTarget(cleanPath string) (davTarget, bool) {
	if s == nil {
		return davTarget{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.primaryTarget == nil || s.primaryTarget.CleanPath != cleanPath {
		return davTarget{}, false
	}
	return *s.primaryTarget, true
}

// requestWork returns the request's recurrence and observance budget,
// creating it on ctx with units the first time it is asked for and returning
// that same pool on every later call this request makes, whatever ctx or
// units they pass: a request answers one REPORT, so only its first caller's
// sizing applies. A nil state (possible
// only outside a DAV request, such as a test building its own tree) answers
// nil, which every pool-aware entry point treats as "no pool".
func (s *davRequestState) requestWork(ctx context.Context, units int) *ical.RequestWork {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.work == nil {
		s.work = ical.NewRequestWork(ctx, units)
	}
	return s.work
}

func invalidateDAVRequestState(ctx context.Context) {
	state := davRequestStateFromContext(ctx)
	if state == nil {
		return
	}
	state.aclEntries.invalidate()
	state.invalidateCollectionResolutions()
	state.mu.Lock()
	state.calendars = make(map[int64]*store.Calendar)
	state.addressBooks = make(map[int64]*store.AddressBook)
	state.calendarAccess = make(map[calendarAccessKey]*store.CalendarAccess)
	state.mu.Unlock()
	if index := state.currentLockIndex(); index != nil {
		index.markStale()
	}
}

// invalidateRequestLocks drops the locks the request has read, so its next
// lock decision reads them from the store again.
func invalidateRequestLocks(ctx context.Context) {
	if index := lockBatchIndexFromContext(ctx); index != nil {
		index.markStale()
	}
}
