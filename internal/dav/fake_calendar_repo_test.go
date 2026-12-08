package dav

import (
	"context"
	"maps"
	"slices"

	"github.com/jw6ventures/calcard/internal/store"
)

type fakeCalendarRepo struct {
	accessible          []store.CalendarAccess
	accessibleByUser    map[int64][]store.CalendarAccess
	calendars           map[int64]*store.Calendar
	listAccessibleCalls int
	getByIDCalls        int
	deleteErr           error
	// accessErr fails every GetAccessible and ListAccessible call when set.
	accessErr error
	// listAccessibleFailures fails the next N ListAccessible calls with
	// errTransientLookup; a negative count fails every call.
	listAccessibleFailures int
	// listAccessibleErr and listByUserErr fail every ListAccessible and
	// ListByUser call when set.
	listAccessibleErr error
	listByUserErr     error
}

type fakeCalendarStateCreator struct {
	calendars    *fakeCalendarRepo
	dead         *fakeDeadPropertyRepo
	locks        *fakeLockRepo
	beforeCreate func()
	createErr    error // returned by CreateCalendarAndState when set
}

func (f *fakeCalendarStateCreator) CreateCalendarAndState(ctx context.Context, cal store.Calendar, dead []store.DeadPropertyMutation, lockPreconditions []store.LockPrecondition, lockPath string, resourcePath func(calendarID int64) string) (*store.Calendar, error) {
	if f.beforeCreate != nil {
		f.beforeCreate()
	}
	if f.createErr != nil {
		return nil, f.createErr
	}
	saved := f.snapshot()
	if !f.lockPreconditionsSatisfied(lockPreconditions) {
		return nil, store.ErrLockConflict
	}
	created, err := f.calendars.Create(ctx, cal)
	if err != nil {
		f.restore(saved)
		return nil, err
	}
	if err := f.attachState(ctx, resourcePath(created.ID), dead, lockPath); err != nil {
		f.restore(saved)
		return nil, err
	}
	return created, nil
}

// fakeCalendarState is a deep copy of everything CreateCalendarAndState
// writes, so a failure part way through can roll it all back as the store's
// transaction does.
type fakeCalendarState struct {
	calendars  map[int64]*store.Calendar
	accessible []store.CalendarAccess
	dead       map[string]map[string]store.DeadProperty
	locks      map[string]*store.Lock
}

func (f *fakeCalendarStateCreator) snapshot() fakeCalendarState {
	state := fakeCalendarState{
		calendars:  make(map[int64]*store.Calendar, len(f.calendars.calendars)),
		accessible: append([]store.CalendarAccess(nil), f.calendars.accessible...),
	}
	for id, existing := range f.calendars.calendars {
		copy := *existing
		state.calendars[id] = &copy
	}
	if f.dead != nil {
		state.dead = make(map[string]map[string]store.DeadProperty, len(f.dead.properties))
		for resourcePath, properties := range f.dead.properties {
			state.dead[resourcePath] = make(map[string]store.DeadProperty, len(properties))
			maps.Copy(state.dead[resourcePath], properties)
		}
	}
	if f.locks != nil {
		state.locks = make(map[string]*store.Lock, len(f.locks.locks))
		for token, lock := range f.locks.locks {
			copy := *lock
			state.locks[token] = &copy
		}
	}
	return state
}

func (f *fakeCalendarStateCreator) restore(state fakeCalendarState) {
	f.calendars.calendars = state.calendars
	f.calendars.accessible = state.accessible
	if f.dead != nil {
		f.dead.properties = state.dead
	}
	if f.locks != nil {
		f.locks.locks = state.locks
	}
}

func (f *fakeCalendarStateCreator) lockPreconditionsSatisfied(preconditions []store.LockPrecondition) bool {
	if f.locks == nil {
		return true
	}
	locks := make([]store.Lock, 0, len(f.locks.locks))
	for _, lock := range f.locks.locks {
		locks = append(locks, *lock)
	}
	return store.LockPreconditionsSatisfied(preconditions, locks)
}

// attachState applies the new calendar's dead properties and carries the locks
// held on its pending path over to statePath.
func (f *fakeCalendarStateCreator) attachState(ctx context.Context, statePath string, dead []store.DeadPropertyMutation, lockPath string) error {
	if err := f.applyDeadProperties(ctx, statePath, dead); err != nil {
		return err
	}
	if f.locks == nil {
		return nil
	}
	return f.locks.MoveResourcePath(ctx, lockPath, statePath)
}

func (f *fakeCalendarStateCreator) applyDeadProperties(ctx context.Context, statePath string, dead []store.DeadPropertyMutation) error {
	if len(dead) == 0 {
		return nil
	}
	if f.dead == nil {
		return store.ErrNotFound
	}
	return f.dead.Apply(ctx, statePath, dead)
}

func (f *fakeCalendarRepo) GetByID(ctx context.Context, id int64) (*store.Calendar, error) {
	f.getByIDCalls++
	if f.calendars == nil {
		return nil, nil
	}
	return f.calendars[id], nil
}

func (f *fakeCalendarRepo) ListByUser(ctx context.Context, userID int64) ([]store.Calendar, error) {
	if f.listByUserErr != nil {
		return nil, f.listByUserErr
	}
	if f.calendars == nil {
		return nil, nil
	}
	var result []store.Calendar
	for _, cal := range f.calendars {
		if cal.UserID == userID {
			result = append(result, *cal)
		}
	}
	return result, nil
}

func (f *fakeCalendarRepo) ListAccessible(ctx context.Context, userID int64) ([]store.CalendarAccess, error) {
	f.listAccessibleCalls++
	if f.listAccessibleFailures != 0 {
		f.listAccessibleFailures--
		return nil, errTransientLookup
	}
	if f.listAccessibleErr != nil {
		return nil, f.listAccessibleErr
	}
	if f.accessErr != nil {
		return nil, f.accessErr
	}
	return f.accessibleTo(userID), nil
}

func (f *fakeCalendarRepo) accessibleTo(userID int64) []store.CalendarAccess {
	if f.accessibleByUser != nil {
		return f.accessibleByUser[userID]
	}
	return f.accessible
}

func (f *fakeCalendarRepo) GetAccessible(ctx context.Context, calendarID, userID int64) (*store.CalendarAccess, error) {
	if f.accessErr != nil {
		return nil, f.accessErr
	}
	for _, c := range f.accessibleTo(userID) {
		if c.ID != calendarID {
			continue
		}
		// A fixture may leave an owned calendar's owner unset; it is the
		// requesting user's own.
		if c.UserID == 0 && !c.Shared {
			c.UserID = userID
		}
		return &c, nil
	}
	return nil, nil
}

func (f *fakeCalendarRepo) Create(ctx context.Context, cal store.Calendar) (*store.Calendar, error) {
	if f.calendars == nil {
		f.calendars = map[int64]*store.Calendar{}
	}
	cal.ID = int64(len(f.calendars) + 1)
	copy := cal
	f.calendars[copy.ID] = &copy
	if cal.UserID != 0 {
		f.accessible = append(f.accessible, store.CalendarAccess{Calendar: copy, Editor: true})
	}
	return &copy, nil
}

func (f *fakeCalendarRepo) Update(ctx context.Context, userID, id int64, name string, description, timezone, color *string) error {
	cal, ok := f.calendars[id]
	if !ok || cal.UserID != userID {
		return store.ErrNotFound
	}
	cal.Name = name
	cal.Description = description
	cal.Timezone = timezone
	cal.Color = color
	return nil
}

func (f *fakeCalendarRepo) UpdateProperties(ctx context.Context, id int64, props store.CalendarProperties) error {
	cal, ok := f.calendars[id]
	if !ok {
		return store.ErrNotFound
	}
	cal.Name = props.Name
	cal.Description = props.Description
	cal.DescriptionLang = props.DescriptionLang
	cal.Timezone = props.Timezone
	cal.Color = props.Color
	// The accessible view holds copies, so it is updated alongside the record a
	// PROPFIND after a PROPPATCH would otherwise read stale.
	replaceAccessibleCalendar(f.accessible, id, *cal)
	for _, entries := range f.accessibleByUser {
		replaceAccessibleCalendar(entries, id, *cal)
	}
	return nil
}

func replaceAccessibleCalendar(entries []store.CalendarAccess, id int64, cal store.Calendar) {
	for i := range entries {
		if entries[i].ID == id {
			entries[i].Calendar = cal
		}
	}
}

func (f *fakeCalendarRepo) Rename(ctx context.Context, userID, id int64, name string) error {
	return nil
}

func (f *fakeCalendarRepo) Delete(ctx context.Context, userID, id int64) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	cal, ok := f.calendars[id]
	if !ok {
		return store.ErrNotFound
	}
	if cal.UserID != userID {
		return store.ErrNotFound
	}
	delete(f.calendars, id)
	// Create publishes the calendar into the accessible view, so Delete has to
	// retract it there too or a later read still sees the removed collection.
	f.accessible = slices.DeleteFunc(f.accessible, func(access store.CalendarAccess) bool {
		return access.ID == id
	})
	return nil
}
