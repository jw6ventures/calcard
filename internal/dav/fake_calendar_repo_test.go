package dav

import (
	"context"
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
}

type fakeCalendarStateCreator struct {
	calendars    *fakeCalendarRepo
	dead         *fakeDeadPropertyRepo
	locks        *fakeLockRepo
	beforeCreate func()
}

func (f *fakeCalendarStateCreator) CreateCalendarAndState(ctx context.Context, cal store.Calendar, dead []store.DeadPropertyMutation, lockPreconditions []store.LockPrecondition, lockPath string, resourcePath func(calendarID int64) string) (*store.Calendar, error) {
	if f.beforeCreate != nil {
		f.beforeCreate()
	}
	calendarSnapshot := make(map[int64]*store.Calendar, len(f.calendars.calendars))
	for id, existing := range f.calendars.calendars {
		copy := *existing
		calendarSnapshot[id] = &copy
	}
	accessibleSnapshot := append([]store.CalendarAccess(nil), f.calendars.accessible...)

	var deadSnapshot map[string]map[string]store.DeadProperty
	if f.dead != nil {
		deadSnapshot = make(map[string]map[string]store.DeadProperty, len(f.dead.properties))
		for resourcePath, properties := range f.dead.properties {
			deadSnapshot[resourcePath] = make(map[string]store.DeadProperty, len(properties))
			for name, property := range properties {
				deadSnapshot[resourcePath][name] = property
			}
		}
	}

	var lockSnapshot map[string]*store.Lock
	if f.locks != nil {
		lockSnapshot = make(map[string]*store.Lock, len(f.locks.locks))
		for token, lock := range f.locks.locks {
			copy := *lock
			lockSnapshot[token] = &copy
		}
	}

	restore := func() {
		f.calendars.calendars = calendarSnapshot
		f.calendars.accessible = accessibleSnapshot
		if f.dead != nil {
			f.dead.properties = deadSnapshot
		}
		if f.locks != nil {
			f.locks.locks = lockSnapshot
		}
	}

	if f.locks != nil {
		locks := make([]store.Lock, 0, len(f.locks.locks))
		for _, lock := range f.locks.locks {
			locks = append(locks, *lock)
		}
		if !store.LockPreconditionsSatisfied(lockPreconditions, locks) {
			return nil, store.ErrLockConflict
		}
	}

	created, err := f.calendars.Create(ctx, cal)
	if err != nil {
		restore()
		return nil, err
	}
	statePath := resourcePath(created.ID)
	if len(dead) != 0 {
		if f.dead == nil {
			restore()
			return nil, store.ErrNotFound
		}
		if err := f.dead.Apply(ctx, statePath, dead); err != nil {
			restore()
			return nil, err
		}
	}
	if f.locks != nil {
		if err := f.locks.MoveResourcePath(ctx, lockPath, statePath); err != nil {
			restore()
			return nil, err
		}
	}
	return created, nil
}

func (f *fakeCalendarRepo) GetByID(ctx context.Context, id int64) (*store.Calendar, error) {
	f.getByIDCalls++
	if f.calendars == nil {
		return nil, nil
	}
	return f.calendars[id], nil
}

func (f *fakeCalendarRepo) ListByUser(ctx context.Context, userID int64) ([]store.Calendar, error) {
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
	if f.accessErr != nil {
		return nil, f.accessErr
	}
	if f.accessibleByUser != nil {
		return f.accessibleByUser[userID], nil
	}
	return f.accessible, nil
}

func (f *fakeCalendarRepo) GetAccessible(ctx context.Context, calendarID, userID int64) (*store.CalendarAccess, error) {
	if f.accessErr != nil {
		return nil, f.accessErr
	}
	if f.accessibleByUser != nil {
		for _, c := range f.accessibleByUser[userID] {
			if c.ID == calendarID {
				if c.UserID == 0 && !c.Shared {
					c.UserID = userID
				}
				copy := c
				return &copy, nil
			}
		}
		return nil, nil
	}
	for _, c := range f.accessible {
		if c.ID == calendarID {
			if c.UserID == 0 && !c.Shared {
				c.UserID = userID
			}
			copy := c
			return &copy, nil
		}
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
	for i := range f.accessible {
		if f.accessible[i].ID == id {
			f.accessible[i].Calendar = *cal
		}
	}
	for userID := range f.accessibleByUser {
		entries := f.accessibleByUser[userID]
		for i := range entries {
			if entries[i].ID == id {
				entries[i].Calendar = *cal
			}
		}
	}
	return nil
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
