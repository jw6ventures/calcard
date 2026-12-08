package dav

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func inheritedACLSourcePath(resourcePath string) string {
	cleanPath := cleanDAVPath(resourcePath)
	if strings.HasPrefix(cleanPath, calendarPrefix+"/") {
		collectionPath := calendarCollectionPath(cleanPath)
		if collectionPath != cleanPath {
			return collectionPath
		}
	}
	if strings.HasPrefix(cleanPath, addressBookPrefix+"/") {
		collectionPath := addressBookCollectionPath(cleanPath)
		if collectionPath != cleanPath {
			return collectionPath
		}
	}
	return ""
}

func (h *DavServer) ownerPrincipalForPath(ctx context.Context, user *store.User, resourcePath string) (string, error) {
	cleanPath := cleanDAVPath(resourcePath)
	if strings.HasPrefix(cleanPath, "/dav/principals/") {
		segment := strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, "/dav/principals/"), "/"), "/")[0]
		if id, err := strconv.ParseInt(segment, 10, 64); err == nil {
			return fmt.Sprintf("/dav/principals/%d/", id), nil
		}
	}
	if strings.HasPrefix(cleanPath, "/dav/calendars/") {
		if h == nil || h.store == nil || h.store.Calendars == nil {
			return h.principalURL(user), nil
		}
		segment := strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, "/dav/calendars/"), "/"), "/")[0]
		id, ok, err := h.resolveCalendarID(ctx, user, segment)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) && user != nil {
				return h.principalURL(user), nil
			}
			return "", err
		}
		if ok {
			calendar, err := h.getCalendar(ctx, id)
			if err == nil {
				return fmt.Sprintf("/dav/principals/%d/", calendar.UserID), nil
			}
			if !errors.Is(err, store.ErrNotFound) {
				return "", err
			}
		}
	}
	if strings.HasPrefix(cleanPath, "/dav/addressbooks/") {
		if h == nil || h.store == nil || h.store.AddressBooks == nil {
			return h.principalURL(user), nil
		}
		segment := strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, "/dav/addressbooks/"), "/"), "/")[0]
		id, ok, err := h.resolveAddressBookID(ctx, user, segment)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) && user != nil {
				return h.principalURL(user), nil
			}
			return "", err
		}
		if ok {
			book, err := h.getAddressBook(ctx, id)
			if err == nil {
				return fmt.Sprintf("/dav/principals/%d/", book.UserID), nil
			}
			if !errors.Is(err, store.ErrNotFound) {
				return "", err
			}
		}
	}
	return h.principalURL(user), nil
}

func (h *DavServer) currentUserPrivilegeSetForPath(ctx context.Context, user *store.User, resourcePath string) (*currentUserPrivilegeSet, error) {
	if user == nil {
		return nil, nil
	}

	cleanPath := cleanDAVPath(resourcePath)
	if isGenericDAVPrivilegePath(cleanPath) {
		owner, err := h.isResourceOwner(ctx, user, cleanPath)
		if err != nil {
			return nil, err
		}
		if owner {
			return currentUserPrivilegeSetForNames(calendarCurrentPrivilegeNames), nil
		}
	}
	if strings.HasPrefix(cleanPath, "/dav/calendars/") {
		if isBirthdayCalendarPath(ctx, cleanPath) {
			// The birthday calendar is virtual: there is no stored calendar to
			// resolve privileges from, so its collection and objects report the
			// read-only set their collection response advertises rather than
			// reporting the property absent.
			return birthdayCalendarCurrentUserPrivilegeSet(), nil
		}
		segment := singleCollectionSegment(cleanPath, "/dav/calendars/")
		if segment == "" {
			if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Domain == davPathCalendar && target.Resource {
				segment = target.CollectionSegment
			}
		}
		if segment == "" {
			// The calendar home collection (/dav/calendars/) is a generic
			// collection the property applies to: present-empty, not a 404.
			return &currentUserPrivilegeSet{}, nil
		}

		calendarID, ok, err := h.resolveCalendarID(ctx, user, segment)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		access, err := h.loadCalendarWithAnyPrivilege(ctx, user, calendarID, cleanPath)
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if access == nil {
			return nil, nil
		}
		cal := &access.Calendar

		// Resolve the ACL state once and decide every privilege from it
		// instead of one full path/entry resolution per privilege name.
		pc, err := h.calendarPrivilegeContextFor(ctx, user, cal, cleanPath)
		if err != nil {
			return nil, err
		}
		if pc == nil {
			return nil, nil
		}
		privileges := make([]privilege, 0, len(calendarCurrentPrivilegeNames))
		for _, name := range calendarCurrentPrivilegeNames {
			if pc.reports(name) {
				privileges = append(privileges, privilegeElementForName(name))
			}
		}
		// The property applies to this resource, so it is present even when the
		// user holds no privileges. RFC 3744 defines the content model as
		// privilege*, so zero privileges is a present-empty 200, not a 404.
		return &currentUserPrivilegeSet{Privileges: privileges}, nil
	}

	if !strings.HasPrefix(cleanPath, "/dav/addressbooks/") {
		return h.genericCurrentUserPrivilegeSet(ctx, user, cleanPath)
	}

	segment := singleCollectionSegment(cleanPath, "/dav/addressbooks/")
	if segment == "" {
		if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Domain == davPathAddressBook && target.Resource {
			segment = target.CollectionSegment
		}
	}
	if segment == "" {
		// The address-book home collection (/dav/addressbooks/) is a generic
		// collection the property applies to: present-empty, not a 404.
		return &currentUserPrivilegeSet{}, nil
	}

	bookID, ok, err := h.resolveAddressBookID(ctx, user, segment)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	book, err := h.getAddressBook(ctx, bookID)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if book == nil {
		return nil, nil
	}

	pc, err := h.addressBookPrivilegeContextFor(ctx, user, book, cleanPath)
	if err != nil {
		return nil, err
	}
	if pc == nil {
		return nil, nil
	}
	privileges := make([]privilege, 0, len(addressBookCurrentPrivilegeNames))
	for _, name := range addressBookCurrentPrivilegeNames {
		if pc.reports(name) {
			privileges = append(privileges, privilegeElementForName(name))
		}
	}
	// Present even with zero privileges (privilege* content model): return a
	// present-empty set rather than a property-level 404.
	return &currentUserPrivilegeSet{Privileges: privileges}, nil
}

func (h *DavServer) genericCurrentUserPrivilegeSet(ctx context.Context, user *store.User, resourcePath string) (*currentUserPrivilegeSet, error) {
	if h == nil || h.store == nil || h.store.ACLEntries == nil {
		return &currentUserPrivilegeSet{}, nil
	}
	entries, err := h.aclEntriesForResource(ctx, resourcePath)
	if err != nil {
		return nil, err
	}
	principals, err := h.applicablePrincipalsForPath(ctx, user, resourcePath, entries)
	if err != nil {
		return nil, err
	}
	privileges := make([]privilege, 0, len(calendarCurrentPrivilegeNames))
	for _, name := range calendarCurrentPrivilegeNames {
		if aclutil.HeldThroughLayers(principals, name, entries) {
			privileges = append(privileges, privilegeElementForName(name))
		}
	}
	return &currentUserPrivilegeSet{Privileges: privileges}, nil
}

func isGenericDAVPrivilegePath(resourcePath string) bool {
	cleanPath := path.Clean(resourcePath)
	if cleanPath == "/dav" || cleanPath == "/dav/calendars" || cleanPath == "/dav/addressbooks" || cleanPath == "/dav/principals" {
		return true
	}
	if strings.HasPrefix(cleanPath, "/dav/principals/") {
		return len(strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, "/dav/principals/"), "/"), "/")) == 1
	}
	return false
}

func currentUserPrivilegeSetForNames(names []string) *currentUserPrivilegeSet {
	privileges := make([]privilege, 0, len(names))
	for _, name := range names {
		privileges = append(privileges, privilegeElementForName(name))
	}
	return &currentUserPrivilegeSet{Privileges: privileges}
}

// privilegeElementForName maps a privilege name to its XML response element.
func privilegeElementForName(name string) privilege {
	switch name {
	case "all":
		return privilege{All: &struct{}{}}
	case "read":
		return privilege{Read: &readPrivilege{}}
	case "read-free-busy":
		return privilege{ReadFreeBusy: &struct{}{}}
	case "read-acl":
		return privilege{ReadACL: &struct{}{}}
	case "read-current-user-privilege-set":
		return privilege{ReadCurrentUserPrivilegeSet: &struct{}{}}
	case "write":
		return privilege{Write: &struct{}{}}
	case "write-content":
		return privilege{WriteContent: &struct{}{}}
	case "write-properties":
		return privilege{WriteProperties: &struct{}{}}
	case "bind":
		return privilege{Bind: &struct{}{}}
	case "unbind":
		return privilege{Unbind: &struct{}{}}
	case "write-acl":
		return privilege{WriteACL: &struct{}{}}
	case "unlock":
		return privilege{Unlock: &struct{}{}}
	}
	return privilege{}
}

func calendarCurrentUserPrivilegeSetForCalendar(privileges store.CalendarPrivileges) *currentUserPrivilegeSet {
	privileges = privileges.Normalized()
	var privs []privilege
	if privileges.Read {
		privs = append(privs, privilege{Read: &readPrivilege{}})
	}
	if privileges.ReadFreeBusy {
		privs = append(privs, privilege{ReadFreeBusy: &struct{}{}})
	}
	if privileges.Write {
		privs = append(privs, privilege{Write: &struct{}{}})
	}
	if privileges.WriteContent {
		privs = append(privs, privilege{WriteContent: &struct{}{}})
	}
	if privileges.WriteProperties {
		privs = append(privs, privilege{WriteProperties: &struct{}{}})
	}
	if privileges.Bind {
		privs = append(privs, privilege{Bind: &struct{}{}})
	}
	if privileges.Unbind {
		privs = append(privs, privilege{Unbind: &struct{}{}})
	}
	return &currentUserPrivilegeSet{Privileges: privs}
}
