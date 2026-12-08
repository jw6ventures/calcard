package dav

import (
	"context"
	"errors"
	"path"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// canLockPath decides a LOCK on cleanPath. targetExists is lockTargetState's
// answer for the same path, so the privilege checked and the one a refusal
// names both follow from one resolution of the resource the path names.
func (h *DavServer) canLockPath(ctx context.Context, user *store.User, cleanPath string, targetExists bool) (bool, error) {
	switch {
	case strings.HasPrefix(cleanPath, addressBookPrefix+"/"):
		return h.canLockAddressBookPath(ctx, user, cleanPath, targetExists)
	case strings.HasPrefix(cleanPath, calendarPrefix+"/"):
		return h.canLockCalendarPath(ctx, user, cleanPath, targetExists)
	default:
		return false, nil
	}
}

// objectLockPrivilege names the privilege RFC 3744 Appendix B makes a LOCK on
// an object resource need, and the path it is checked on: DAV:write-content on
// an existing object and DAV:bind on the parent of an absent one.
func objectLockPrivilege(cleanPath string, targetExists bool) (privilegePath, privilege string) {
	if targetExists {
		return cleanPath, "write-content"
	}
	return path.Dir(cleanPath), "bind"
}

// lockRefusal is the refusal a LOCK canLockPath refused answers with. Like a
// PUT's, it names the resource by the request's own path.
func (h *DavServer) lockRefusal(ctx context.Context, user *store.User, cleanPath string, targetExists bool) error {
	absentRefusal := requirePrivilegeAt(errPrivilegeNotGranted, path.Dir(cleanPath), "bind")
	if !targetExists {
		return absentRefusal
	}
	refusal := requirePrivilegeAt(errPrivilegeNotGranted, cleanPath, "write-content")
	if target := parsedDAVTarget(ctx, cleanPath); !target.Valid || !target.Resource {
		return refusal
	}
	return h.existingObjectWriteRefusal(ctx, user, cleanPath, refusal, func() error {
		lockableIfAbsent, err := h.canLockPath(ctx, user, cleanPath, false)
		if err != nil {
			return requirePrivilegeAt(err, path.Dir(cleanPath), "bind")
		}
		if lockableIfAbsent {
			return nil
		}
		return absentRefusal
	})
}

func (h *DavServer) lockTargetExists(ctx context.Context, user *store.User, cleanPath string) (bool, error) {
	exists, _, err := h.lockTargetState(ctx, user, cleanPath)
	return exists, err
}

// lockTargetState reports whether the resource cleanPath names exists and, for
// an object resource, the state a lock taken on it expects, both from one read.
func (h *DavServer) lockTargetState(ctx context.Context, user *store.User, cleanPath string) (bool, *store.DAVResourceState, error) {
	switch {
	case strings.HasPrefix(cleanPath, addressBookPrefix+"/"):
		if addressBookID, resourceName, matched, err := h.parseAddressBookResourcePath(ctx, user, cleanPath); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return false, nil, nil
			}
			return false, nil, err
		} else if matched {
			if h == nil || h.store == nil || h.store.Contacts == nil {
				return true, nil, nil
			}
			existing, err := h.store.Contacts.GetByResourceName(ctx, addressBookID, resourceName)
			if err != nil {
				return false, nil, err
			}
			state := store.ContactDAVResourceState(existing)
			if existing == nil {
				state.ResourceName = resourceName
			}
			return existing != nil, &state, nil
		}

		segment := singleCollectionSegment(cleanPath, addressBookPrefix+"/")
		if segment == "" {
			return false, nil, nil
		}
		_, ok, err := h.resolveAddressBookID(ctx, user, segment)
		if errors.Is(err, store.ErrNotFound) {
			return false, nil, nil
		}
		return ok, nil, err
	case strings.HasPrefix(cleanPath, calendarPrefix+"/"):
		if calendarID, resourceName, matched, err := h.parseCalendarResourcePath(ctx, user, cleanPath); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return false, nil, nil
			}
			return false, nil, err
		} else if matched {
			if h == nil || h.store == nil || h.store.Events == nil {
				return true, nil, nil
			}
			existing, err := h.store.Events.GetByResourceName(ctx, calendarID, resourceName)
			if err != nil {
				return false, nil, err
			}
			state := store.EventDAVResourceState(existing)
			if existing == nil {
				state.ResourceName = resourceName
			}
			return existing != nil, &state, nil
		}

		segment := singleCollectionSegment(cleanPath, calendarPrefix+"/")
		if segment == "" {
			return false, nil, nil
		}
		_, ok, err := h.resolveCalendarID(ctx, user, segment)
		if errors.Is(err, store.ErrNotFound) {
			return false, nil, nil
		}
		return ok, nil, err
	default:
		return true, nil, nil
	}
}

func (h *DavServer) canLockAddressBookPath(ctx context.Context, user *store.User, cleanPath string, targetExists bool) (bool, error) {
	if addressBookID, _, matched, err := h.parseAddressBookResourcePath(ctx, user, cleanPath); err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errAmbiguousAddressBook) {
			return false, nil
		}
		return false, err
	} else if matched {
		book, err := h.getAddressBook(ctx, addressBookID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return false, nil
			}
			return false, err
		}
		privilegePath, privilege := objectLockPrivilege(cleanPath, targetExists)
		if err := h.requireAddressBookPrivilege(ctx, user, book, privilegePath, privilege); err != nil {
			if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}

	segment := singleCollectionSegment(cleanPath, addressBookPrefix+"/")
	if segment == "" {
		return false, nil
	}
	addressBookID, ok, err := h.resolveAddressBookID(ctx, user, segment)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return true, nil
		}
		if errors.Is(err, errAmbiguousAddressBook) {
			return false, nil
		}
		return false, err
	}
	if !ok {
		return true, nil
	}
	book, err := h.getAddressBook(ctx, addressBookID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if err := h.requireAddressBookPrivilege(ctx, user, book, cleanPath, "write-content"); err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (h *DavServer) canLockCalendarPath(ctx context.Context, user *store.User, cleanPath string, targetExists bool) (bool, error) {
	if calendarID, _, matched, err := h.parseCalendarResourcePath(ctx, user, cleanPath); err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errAmbiguousCalendar) {
			return false, nil
		}
		return false, err
	} else if matched {
		if calendarID == birthdayCalendarID {
			return false, nil
		}
		cal, err := h.getCalendar(ctx, calendarID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
				return false, nil
			}
			return false, err
		}
		privilegePath, privilege := objectLockPrivilege(cleanPath, targetExists)
		if err := h.requireCalendarPrivilege(ctx, user, cal, privilegePath, privilege); err != nil {
			if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}

	segment := singleCollectionSegment(cleanPath, calendarPrefix+"/")
	if segment == "" {
		return false, nil
	}
	calendarID, ok, err := h.resolveCalendarID(ctx, user, segment)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return true, nil
		}
		if errors.Is(err, errAmbiguousCalendar) {
			return false, nil
		}
		return false, err
	}
	if !ok {
		return true, nil
	}
	if calendarID == birthdayCalendarID {
		return false, nil
	}
	cal, err := h.loadCalendar(ctx, user, calendarID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
			return false, nil
		}
		return false, err
	}
	if err := h.requireCalendarPrivilege(ctx, user, &cal.Calendar, cleanPath, "write-content"); err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func singleCollectionSegment(cleanPath, prefix string) string {
	trimmed := strings.Trim(strings.TrimPrefix(cleanPath, prefix), "/")
	if trimmed == "" || strings.Contains(trimmed, "/") {
		return ""
	}
	return strings.TrimSpace(trimmed)
}
