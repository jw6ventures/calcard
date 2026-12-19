package dav

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// The stored access a member write takes from the calendar row for the
// calendar's owner (memoizeOwnerCalendarAccess) is the one
// Calendars.GetAccessible returns for the owner, field for field, whatever the
// calendar's ACL says. A sharee's is not taken from the row.
func TestPostgres_OwnerCalendarAccessFromRowMatchesGetAccessible(t *testing.T) {
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	sharee, err := db.Users.UpsertOAuthUser(ctx, "sharee", "sharee@example.test", "Sharee", "Sharee")
	if err != nil {
		t.Fatal(err)
	}
	description, timezone, color := "Team calendar", "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n", "#123456"
	cal, err := db.Calendars.Create(ctx, store.Calendar{
		UserID: owner.ID, Name: "Work", Description: &description, Timezone: &timezone, Color: &color,
		SupportedComponents: []string{"VEVENT", "VTODO"},
	})
	if err != nil {
		t.Fatal(err)
	}
	collectionPath := fmt.Sprintf("/dav/calendars/%d", cal.ID)
	if err := db.ACLEntries.SetACL(ctx, collectionPath, []store.ACLEntry{
		{ResourcePath: collectionPath, PrincipalHref: fmt.Sprintf("/dav/principals/%d/", owner.ID), IsGrant: false, Privilege: "all"},
		{ResourcePath: collectionPath, PrincipalHref: fmt.Sprintf("/dav/principals/%d/", sharee.ID), IsGrant: true, Privilege: "read"},
	}); err != nil {
		t.Fatal(err)
	}

	want, err := db.Calendars.GetAccessible(ctx, cal.ID, owner.ID)
	if err != nil || want == nil {
		t.Fatalf("GetAccessible for the owner = %v, %v", want, err)
	}
	row, err := db.Calendars.GetByID(ctx, cal.ID)
	if err != nil || row == nil {
		t.Fatalf("GetByID = %v, %v", row, err)
	}
	requestCtx := withDAVRequestState(ctx)
	state := davRequestStateFromContext(requestCtx)
	state.putCalendar(row)
	memoizeOwnerCalendarAccess(requestCtx, sharee, cal.ID)
	if _, memoized := state.memoizedCalendarAccess(calendarAccessKey{calendarID: cal.ID, userID: sharee.ID}); memoized {
		t.Error("recorded a sharee's access from the calendar row")
	}
	memoizeOwnerCalendarAccess(requestCtx, owner, cal.ID)
	got, memoized := state.memoizedCalendarAccess(calendarAccessKey{calendarID: cal.ID, userID: owner.ID})
	if !memoized || got == nil {
		t.Fatal("recorded no access for the owner")
	}

	// The rows are read twice, so their times are equal instants that need
	// not share a *time.Location.
	if !got.CreatedAt.Equal(want.CreatedAt) || !got.UpdatedAt.Equal(want.UpdatedAt) {
		t.Errorf("times = %v, %v; want %v, %v", got.CreatedAt, got.UpdatedAt, want.CreatedAt, want.UpdatedAt)
	}
	got.CreatedAt, got.UpdatedAt = want.CreatedAt, want.UpdatedAt
	if !reflect.DeepEqual(*got, *want) {
		t.Errorf("access from the row = %+v\nGetAccessible = %+v", *got, *want)
	}
}
