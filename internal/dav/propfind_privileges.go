package dav

import (
	"context"
	"errors"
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
	switch {
	case strings.HasPrefix(cleanPath, principalPrefix+"/"):
		if id, err := strconv.ParseInt(collectionSegmentOf(cleanPath, principalPrefix), 10, 64); err == nil {
			return aclutil.PrincipalHref(id), nil
		}
	case strings.HasPrefix(cleanPath, calendarPrefix+"/"):
		ownerID, found, err := h.calendarOwner(ctx, user, collectionSegmentOf(cleanPath, calendarPrefix))
		if found {
			return aclutil.PrincipalHref(ownerID), nil
		}
		if err != nil && !(errors.Is(err, store.ErrNotFound) && user != nil) {
			return "", err
		}
	case strings.HasPrefix(cleanPath, addressBookPrefix+"/"):
		ownerID, found, err := h.addressBookOwner(ctx, user, collectionSegmentOf(cleanPath, addressBookPrefix))
		if found {
			return aclutil.PrincipalHref(ownerID), nil
		}
		if err != nil && !(errors.Is(err, store.ErrNotFound) && user != nil) {
			return "", err
		}
	}
	return aclutil.PrincipalHref(user.ID), nil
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
			return currentUserPrivilegeSetForNames(currentUserPrivilegeNames), nil
		}
	}
	switch {
	case strings.HasPrefix(cleanPath, calendarPrefix+"/"):
		return h.calendarCurrentUserPrivilegeSet(ctx, user, cleanPath)
	case strings.HasPrefix(cleanPath, addressBookPrefix+"/"):
		return h.addressBookCurrentUserPrivilegeSet(ctx, user, cleanPath)
	}
	return h.genericCurrentUserPrivilegeSet(ctx, user, cleanPath)
}

// privilegeSetSegment is the collection segment of cleanPath, a path under
// prefix in domain: its single segment, or the collection of the object it
// names. It is "" for the home collection.
func privilegeSetSegment(ctx context.Context, cleanPath, prefix string, domain davPathDomain) string {
	if segment := singleCollectionSegment(cleanPath, prefix+"/"); segment != "" {
		return segment
	}
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Domain == domain && target.Resource {
		return target.CollectionSegment
	}
	return ""
}

func (h *DavServer) calendarCurrentUserPrivilegeSet(ctx context.Context, user *store.User, cleanPath string) (*currentUserPrivilegeSet, error) {
	if isBirthdayCalendarPath(ctx, cleanPath) {
		// The birthday calendar is virtual: there is no stored calendar to
		// resolve privileges from, so its collection and objects report the
		// read-only set their collection response advertises rather than
		// reporting the property absent.
		return birthdayCalendarCurrentUserPrivilegeSet(), nil
	}
	segment := privilegeSetSegment(ctx, cleanPath, calendarPrefix, davPathCalendar)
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

	// Resolve the ACL state once and decide every privilege from it
	// instead of one full path/entry resolution per privilege name.
	pc, err := h.calendarPrivilegeContextFor(ctx, user, &access.Calendar, cleanPath)
	if err != nil || pc == nil {
		return nil, err
	}
	// The property applies to this resource, so it is present even when the
	// user holds no privileges. RFC 3744 defines the content model as
	// privilege*, so zero privileges is a present-empty 200, not a 404.
	return pc.currentUserPrivilegeSet(), nil
}

func (h *DavServer) addressBookCurrentUserPrivilegeSet(ctx context.Context, user *store.User, cleanPath string) (*currentUserPrivilegeSet, error) {
	segment := privilegeSetSegment(ctx, cleanPath, addressBookPrefix, davPathAddressBook)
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
	if err != nil || pc == nil {
		return nil, err
	}
	// Present even with zero privileges (privilege* content model): return a
	// present-empty set rather than a property-level 404.
	return pc.currentUserPrivilegeSet(), nil
}

func (h *DavServer) genericCurrentUserPrivilegeSet(ctx context.Context, user *store.User, resourcePath string) (*currentUserPrivilegeSet, error) {
	if h == nil || !h.hasACLStore() {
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
	return currentUserPrivilegeSetWhere(func(name string) bool {
		return aclutil.HeldThroughLayers(principals, name, entries)
	}), nil
}

// currentUserPrivilegeSetWhere lists, in currentUserPrivilegeNames order, the
// privileges held reports.
func currentUserPrivilegeSetWhere(held func(name string) bool) *currentUserPrivilegeSet {
	privileges := make([]privilege, 0, len(currentUserPrivilegeNames))
	for _, name := range currentUserPrivilegeNames {
		if held(name) {
			privileges = append(privileges, privilegeElementForName(name))
		}
	}
	return &currentUserPrivilegeSet{Privileges: privileges}
}

func isGenericDAVPrivilegePath(resourcePath string) bool {
	cleanPath := path.Clean(resourcePath)
	if isDAVRootPath(cleanPath) {
		return true
	}
	if strings.HasPrefix(cleanPath, principalPrefix+"/") {
		return len(strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, principalPrefix+"/"), "/"), "/")) == 1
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
