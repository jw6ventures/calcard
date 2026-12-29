package dav

import (
	"context"
	"errors"
	"strconv"

	"github.com/jw6ventures/calcard/internal/store"
)

// collectionSegmentUnresolved reports whether err, from resolveCalendarID or
// resolveAddressBookID, says the segment names no single collection of the
// user's -- none, or more than one -- rather than that the lookup failed. The
// first is the client's answer (a 404 or 409, or a member 404 in a multiget);
// the second is the server's and is answered as a failure.
func isAmbiguousCollection(err error) bool {
	return errors.Is(err, errAmbiguousCalendar) || errors.Is(err, errAmbiguousAddressBook)
}

func collectionSegmentUnresolved(err error) bool {
	return errors.Is(err, store.ErrNotFound) || isAmbiguousCollection(err)
}

func (h *DavServer) resolveAddressBookID(ctx context.Context, user *store.User, segment string) (int64, bool, error) {
	return h.resolveAddressBookIDIn(ctx, user, segment, func() ([]store.AddressBook, error) {
		return h.ownAddressBooks(ctx, user)
	})
}

// resolveAddressBookIDIn is resolveAddressBookID matching a segment the
// request has not resolved yet against the address books books returns, which
// must be those user owns.
func (h *DavServer) resolveAddressBookIDIn(ctx context.Context, user *store.User, segment string, books func() ([]store.AddressBook, error)) (int64, bool, error) {
	if segment == "" {
		return 0, false, nil
	}
	if id, err := strconv.ParseInt(segment, 10, 64); err == nil {
		return id, true, nil
	}
	if user == nil {
		return 0, false, store.ErrNotFound
	}
	key := collectionResolutionKey{userID: user.ID, prefix: addressBookPrefix, segment: segment}
	if state := davRequestStateFromContext(ctx); state != nil {
		if result, ok := state.collectionResolution(key); ok {
			return result.id, result.ok, result.err
		}
	}
	owned, err := books()
	var book *store.AddressBook
	if err == nil {
		book, err = addressBookBoundBy(owned, segment)
	}
	result := collectionResolutionResult{}
	if err != nil {
		if errors.Is(err, errAmbiguousAddressBook) {
			result.err = errAmbiguousAddressBook
		} else if errors.Is(err, store.ErrNotFound) {
			result.err = store.ErrNotFound
		} else {
			return 0, false, err
		}
	} else {
		result.id = book.ID
		result.ok = true
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		state.putCollectionResolution(key, result)
	}
	return result.id, result.ok, result.err
}

func (h *DavServer) resolveCalendarID(ctx context.Context, user *store.User, segment string) (int64, bool, error) {
	return h.resolveCalendarIDIn(ctx, user, segment, func() ([]store.CalendarAccess, error) {
		return h.accessibleCalendars(ctx, user)
	})
}

// resolveCalendarIDIn is resolveCalendarID matching a segment the request has
// not resolved yet against the calendars calendars returns, which must be
// those user can access.
func (h *DavServer) resolveCalendarIDIn(ctx context.Context, user *store.User, segment string, calendars func() ([]store.CalendarAccess, error)) (int64, bool, error) {
	if segment == "" {
		return 0, false, nil
	}
	if id, err := strconv.ParseInt(segment, 10, 64); err == nil {
		return id, true, nil
	}
	if user == nil {
		return 0, false, store.ErrNotFound
	}
	if h.store == nil || h.store.Calendars == nil {
		return 0, false, nil
	}
	key := collectionResolutionKey{userID: user.ID, prefix: calendarPrefix, segment: segment}
	if state := davRequestStateFromContext(ctx); state != nil {
		if result, ok := state.collectionResolution(key); ok {
			return result.id, result.ok, result.err
		}
	}
	accessible, err := calendars()
	var cal *store.CalendarAccess
	if err == nil {
		cal, err = calendarBoundBy(accessible, user, segment)
	}
	result := collectionResolutionResult{}
	if err != nil {
		if errors.Is(err, errAmbiguousCalendar) {
			result.err = errAmbiguousCalendar
		} else if errors.Is(err, store.ErrNotFound) {
			result.err = store.ErrNotFound
		} else {
			return 0, false, err
		}
	} else {
		result.id = cal.ID
		result.ok = true
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		state.putCollectionResolution(key, result)
	}
	return result.id, result.ok, result.err
}

func (h *DavServer) parseCalendarResourcePath(ctx context.Context, user *store.User, rawPath string) (int64, string, bool, error) {
	target := parsedDAVTarget(ctx, rawPath)
	if !target.Valid || target.Domain != davPathCalendar || !target.Resource {
		return 0, "", false, nil
	}
	id, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
	if err != nil {
		if errors.Is(err, errAmbiguousCalendar) {
			return 0, target.ResourceName, true, errAmbiguousCalendar
		}
		if errors.Is(err, store.ErrNotFound) {
			return 0, target.ResourceName, true, err
		}
		return 0, "", false, err
	}
	if !ok {
		return 0, target.ResourceName, true, store.ErrNotFound
	}
	name, err := h.resolveMemberName(ctx, davPathCalendar, id, target.MemberSegment)
	if err != nil {
		return 0, "", false, err
	}
	return id, name, true, nil
}

func (h *DavServer) parseAddressBookResourcePath(ctx context.Context, user *store.User, rawPath string) (int64, string, bool, error) {
	target := parsedDAVTarget(ctx, rawPath)
	if !target.Valid || target.Domain != davPathAddressBook || !target.Resource {
		return 0, "", false, nil
	}
	id, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
	if err != nil {
		if errors.Is(err, errAmbiguousAddressBook) {
			return 0, target.ResourceName, true, errAmbiguousAddressBook
		}
		if errors.Is(err, store.ErrNotFound) {
			return 0, target.ResourceName, true, err
		}
		return 0, "", false, err
	}
	if !ok {
		return 0, target.ResourceName, true, store.ErrNotFound
	}
	name, err := h.resolveMemberName(ctx, davPathAddressBook, id, target.MemberSegment)
	if err != nil {
		return 0, "", false, err
	}
	return id, name, true, nil
}

// parseResourcePath extracts the numeric collection ID and resource name from a
// percent-encoded DAV:href, absolute or not. The boolean reports whether the
// href matched the expected prefix and named both parts.
func parseResourcePath(href, prefix string) (int64, string, bool) {
	target := parseDAVTarget(normalizeDAVHref(href))
	if !target.Valid || !target.Resource || target.Domain != domainForPrefix(prefix) {
		return 0, "", false
	}
	id, err := strconv.ParseInt(target.CollectionSegment, 10, 64)
	if err != nil {
		return 0, "", false
	}
	return id, target.ResourceName, true
}
