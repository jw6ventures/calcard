package store

import (
	"context"
	"errors"
	"testing"
)

// newDefaultCalendarUser is a user of f with no calendar yet.
func newDefaultCalendarUser(t *testing.T, f *lockStateFixture) int64 {
	t.Helper()
	user, err := f.base.Users.UpsertOAuthUser(context.Background(), "subject-default-calendar", "default-calendar@example.test", "Default Calendar", "Default")
	if err != nil {
		t.Fatal(err)
	}
	return user.ID
}

func assertOneCalendar(t *testing.T, f *lockStateFixture, userID int64) {
	t.Helper()
	calendars, err := f.base.Calendars.ListByUser(context.Background(), userID)
	if err != nil || len(calendars) != 1 {
		t.Fatalf("calendars = %#v, %v; want only the one created first", calendars, err)
	}
}

// A user's default calendar is created only when, once its creation holds the
// naming locks of the name Default and of the segment default, the user still
// has no calendar: one a concurrent MKCALENDAR of /dav/calendars/Default/ or
// /dav/calendars/default/ created while it waited, holding the naming locks
// of its own name and slug, is found, and the user is not left with two
// calendars a segment default names.
func TestPostgres_DefaultCalendarFindsOneCreatedWhileItWaits(t *testing.T) {
	for _, segment := range []string{"Default", "default"} {
		t.Run(segment, func(t *testing.T) {
			ctx := context.Background()
			f := newLockStateFixture(t)
			userID := newDefaultCalendarUser(t, f)
			slug := "default"
			holder, pid := f.hold(f.baseDB, collectionNamingLockPaths(CollectionKindCalendar, segment, &slug)...)
			f.exec(holder, `INSERT INTO calendars (user_id, name, slug) VALUES ($1, $2, $3)`, userID, segment, slug)
			if err := f.whileHeld(holder, pid, nil, func() error { return f.base.ensureDefaultCalendar(ctx, userID) }); err != nil {
				t.Fatalf("ensureDefaultCalendar() after a concurrent MKCALENDAR of %s = %v, want nil", segment, err)
			}
			assertOneCalendar(t, f, userID)
		})
	}
}

// The other order: a MKCALENDAR of /dav/calendars/Default/ found the name
// free before the user's default calendar was created, and creates its
// calendar only once it holds the naming locks of its name and slug. The
// default calendar, named Default with no slug, committed meanwhile, so the
// segment would name two calendars: the creation is refused with
// ErrConflict, which the MKCALENDAR answers as resource-must-be-null.
func TestPostgres_CalendarCreationFindsTheDefaultCalendarCreatedWhileItWaits(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	userID := newDefaultCalendarUser(t, f)
	defaultSlug := "default"
	holder, pid := f.hold(f.baseDB, collectionNamingLockPaths(CollectionKindCalendar, "Default", &defaultSlug)...)
	f.exec(holder, `INSERT INTO calendars (user_id, name) VALUES ($1, 'Default')`, userID)
	slug := "default"
	err := f.whileHeld(holder, pid, nil, func() error {
		_, err := f.base.CreateCalendarAndState(ctx, Calendar{UserID: userID, Name: "Default", Slug: &slug}, nil, nil, "", calendarCollectionLockPath)
		return err
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("CreateCalendarAndState() after the default calendar was created = %v, want ErrConflict", err)
	}
	assertOneCalendar(t, f, userID)
}
