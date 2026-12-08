package dav

import (
	"context"
	"errors"

	"github.com/jw6ventures/calcard/internal/store"
)

// canReadObjectAt reports whether user may read the calendar or address object
// resource cleanPath names, as GET decides it.
func (h *DavServer) canReadObjectAt(ctx context.Context, user *store.User, cleanPath string) (bool, error) {
	err := h.requireObjectRead(ctx, user, cleanPath)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, store.ErrNotFound), errors.Is(err, errForbidden),
		errors.Is(err, errAmbiguousCalendar), errors.Is(err, errAmbiguousAddressBook):
		return false, nil
	default:
		return false, err
	}
}

func (h *DavServer) requireObjectRead(ctx context.Context, user *store.User, cleanPath string) error {
	if calendarID, resourceName, matched, err := h.parseCalendarResourcePath(ctx, user, cleanPath); err != nil {
		return err
	} else if matched {
		_, err := h.loadCalendarForObjectRead(ctx, user, calendarID, resourceName)
		return err
	}
	if addressBookID, resourceName, matched, err := h.parseAddressBookResourcePath(ctx, user, cleanPath); err != nil {
		return err
	} else if matched {
		_, err := h.loadAddressBookForObjectRead(ctx, user, addressBookID, resourceName)
		return err
	}
	return store.ErrNotFound
}
