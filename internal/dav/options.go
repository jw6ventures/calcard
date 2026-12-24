package dav

import (
	"context"
	"errors"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// davAllowMethods lists, in header order, the methods a DAV resource may
// support. allowedMethods removes those the target's kind cannot serve.
var davAllowMethods = []string{http.MethodOptions, http.MethodHead, http.MethodGet, methodPropfind, methodProppatch, methodMkcol, methodMkcalendar, http.MethodPut, http.MethodDelete, methodReport, methodCopy, methodMove, methodLock, methodUnlock, methodACL}

// birthdayWriteMethods are the methods that would change the read-only
// birthday calendar or its members, in Allow-header order.
var birthdayWriteMethods = []string{methodMkcol, methodMkcalendar, http.MethodPut, http.MethodDelete, methodCopy, methodMove, methodLock, methodUnlock, methodACL}

// allowResourceKind classifies a DAV path by what it can be: the fixed structure
// above the collections, a collection, or a member of one.
type allowResourceKind int

const (
	// allowKindOther is a path the default modules do not own, such as an
	// extension's. It keeps the full method list and is not enforced.
	allowKindOther allowResourceKind = iota
	// allowKindStructure is the service root and the principal tree, which
	// clients can only read the properties of.
	allowKindStructure
	allowKindCalendarHome
	allowKindCalendar
	allowKindCalendarObject
	allowKindAddressBookHome
	allowKindAddressBook
	allowKindAddressObject
	// allowKindSlashMember is a member of either whose name holds a slash,
	// written %2F, which is served for reading only (unservableTargetStatus).
	allowKindSlashMember
	// The generated birthday calendar is read-only.
	allowKindBirthdayCalendar
	allowKindBirthdayObject
)

// unsupportedMethods are the methods a resource of each kind does not serve,
// which the dispatcher answers 405 and OPTIONS leaves out of Allow. A path
// that may name a resource still to be created keeps the method that creates
// it: a calendar or address book path keeps MKCOL or MKCALENDAR, because the
// path alone cannot tell whether it names a nested or misplaced collection,
// which is refused with RFC 4791's location precondition, nor whether it
// names an existing address book (resourceAllowedMethods). Collections do not
// keep PUT: put() answers 405 for them.
// GET and HEAD have no representation to return for a collection, a principal
// or the service root. The birthday calendar's write methods are refused 403
// before this table is consulted and are left out so a client sees it is
// read-only.
var unsupportedMethods = map[allowResourceKind][]string{
	allowKindStructure:        {http.MethodGet, http.MethodHead, methodProppatch, methodMkcol, methodMkcalendar, http.MethodPut, http.MethodDelete, methodCopy, methodMove},
	allowKindCalendarHome:     {http.MethodGet, http.MethodHead, methodProppatch, methodMkcol, http.MethodPut, http.MethodDelete, methodCopy, methodMove},
	allowKindCalendar:         {http.MethodGet, http.MethodHead, methodMkcol, http.MethodPut},
	allowKindCalendarObject:   {methodMkcol},
	allowKindAddressBookHome:  {http.MethodGet, http.MethodHead, methodProppatch, methodMkcol, methodMkcalendar, http.MethodPut, http.MethodDelete, methodCopy, methodMove},
	allowKindAddressBook:      {http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete, methodCopy, methodMove},
	allowKindAddressObject:    {methodMkcol, methodMkcalendar},
	allowKindSlashMember:      slices.DeleteFunc(slices.Clone(davAllowMethods), readSnapshotMethod),
	allowKindBirthdayCalendar: append([]string{http.MethodGet, http.MethodHead}, birthdayWriteMethods...),
	allowKindBirthdayObject:   birthdayWriteMethods,
}

// classifyAllowResource classifies the resource at cleanPath by its parsed
// target (parsedDAVTarget), which keeps a member segment's escaped slash.
func classifyAllowResource(ctx context.Context, cleanPath string) allowResourceKind {
	switch {
	case cleanPath == davRootPath || cleanPath == principalPrefix || strings.HasPrefix(cleanPath, principalPrefix+"/"):
		return allowKindStructure
	case cleanPath == calendarPrefix:
		return allowKindCalendarHome
	case cleanPath == addressBookPrefix:
		return allowKindAddressBookHome
	}
	target := parsedDAVTarget(ctx, cleanPath)
	switch {
	case !target.Valid || target.CollectionSegment == "":
		return allowKindOther
	case target.Resource && strings.Contains(target.MemberSegment, "/"):
		return allowKindSlashMember
	case isBirthdayCalendarTarget(target) && target.Resource:
		return allowKindBirthdayObject
	case isBirthdayCalendarTarget(target):
		return allowKindBirthdayCalendar
	case target.Domain == davPathCalendar && target.Resource:
		return allowKindCalendarObject
	case target.Domain == davPathCalendar:
		return allowKindCalendar
	case target.Domain == davPathAddressBook && target.Resource:
		return allowKindAddressObject
	case target.Domain == davPathAddressBook:
		return allowKindAddressBook
	}
	return allowKindOther
}

func (h *DavServer) davHeaderForPath(cleanPath string) string {
	if cleanPath == davRootPath {
		return "1, 2, 3, access-control, calendar-access, addressbook"
	}
	if h.davRegistry().isExtensionPath(cleanPath) {
		return "1, 2, 3, access-control"
	}
	return "1, 2, 3, access-control, calendar-access, addressbook, extended-mkcol"
}

func (h *DavServer) options(w http.ResponseWriter, r *http.Request) {
	cleanPath := path.Clean(r.URL.Path)
	h.logger().Trace("Options", "OPTIONS %s", cleanPath)
	w.Header().Set("Allow", h.resourceAllowHeader(r.Context(), cleanPath))
	w.Header().Set("DAV", h.davHeaderForPath(cleanPath))
	w.WriteHeader(http.StatusNoContent)
}

// resourceAllowHeader is the Allow header of the resource at cleanPath as the
// request's user finds it (resourceAllowedMethods).
func (h *DavServer) resourceAllowHeader(ctx context.Context, cleanPath string) string {
	return strings.Join(h.resourceAllowedMethods(ctx, cleanPath), ", ")
}

// resourceAllowedMethods is allowedMethods for the resource at cleanPath as
// the request's user finds it: MKCOL only creates at an unmapped URL (RFC 4918
// §9.3.1), so an address book path that names an address book does not serve
// it. Only the Allow header depends on the lookup, so a store that cannot
// answer it leaves the path's own methods rather than fail an OPTIONS or a
// 405 that needs nothing else from the store.
func (h *DavServer) resourceAllowedMethods(ctx context.Context, cleanPath string) []string {
	if classifyAllowResource(ctx, cleanPath) != allowKindAddressBook {
		return h.allowedMethods(ctx, cleanPath)
	}
	user, _ := auth.UserFromContext(ctx)
	mapped, err := h.addressBookPathMapped(ctx, user, cleanPath)
	if err != nil {
		h.logger().Warn("Options", "Allow for %s left unresolved, listing the path's own methods: %v", cleanPath, err)
		return h.allowedMethods(ctx, cleanPath)
	}
	if mapped {
		return h.mappedAddressBookAllowedMethods(ctx, cleanPath)
	}
	return h.allowedMethods(ctx, cleanPath)
}

// addressBookPathMapped reports whether the address book path cleanPath names
// an address book user can see. A numeric segment names the book with that
// ID, which counts only when user may read it, so a book that is someone
// else's answers as a missing one does. A name names the one of user's books
// that holds it, or whose name MKCOL would take there (errTrimmedNameTaken);
// "." and "..", which no book may take, name none. Without a user nothing can
// be resolved.
func (h *DavServer) addressBookPathMapped(ctx context.Context, user *store.User, cleanPath string) (bool, error) {
	segment := strings.TrimSpace(path.Base(cleanPath))
	if user == nil || isDotSegment(segment) {
		return false, nil
	}
	if id, err := strconv.ParseInt(segment, 10, 64); err == nil {
		_, err := h.loadAddressBookWithPrivilege(ctx, user, id, collectionResourcePath(addressBookPrefix, id), "read")
		if err == nil {
			return true, nil
		}
		if errors.Is(err, store.ErrNotFound) || isPrivilegeRefusal(err) {
			return false, nil
		}
		return false, err
	}
	canonicalPath, err := h.canonicalDAVPath(ctx, user, cleanPath)
	if errors.Is(err, errTrimmedNameTaken) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	_, pending := publicPendingCollectionPath(canonicalPath)
	return !pending, nil
}

// mappedAddressBookAllowedMethods are the methods an existing address book at
// cleanPath serves: its kind's, without MKCOL.
func (h *DavServer) mappedAddressBookAllowedMethods(ctx context.Context, cleanPath string) []string {
	return slices.DeleteFunc(h.allowedMethods(ctx, cleanPath), func(method string) bool { return method == methodMkcol })
}

// allowedMethods lists the methods the resource at cleanPath serves: those its
// kind supports, then the methods extensions register for the path, of which
// a member served for reading only keeps those that read.
func (h *DavServer) allowedMethods(ctx context.Context, cleanPath string) []string {
	kind := classifyAllowResource(ctx, cleanPath)
	unsupported := unsupportedMethods[kind]
	copyMove := supportsCopyMove(cleanPath)
	allow := make([]string, 0, len(davAllowMethods))
	for _, method := range davAllowMethods {
		if slices.Contains(unsupported, method) || (!copyMove && (method == methodCopy || method == methodMove)) {
			continue
		}
		allow = append(allow, method)
	}
	extensionMethods := h.davRegistry().registeredMethodsForPath(cleanPath)
	slices.Sort(extensionMethods)
	for _, method := range extensionMethods {
		if slices.Contains(allow, method) || (kind == allowKindSlashMember && !readSnapshotMethod(method)) {
			continue
		}
		allow = append(allow, method)
		if method == http.MethodGet && !slices.Contains(allow, http.MethodHead) {
			allow = append(allow, http.MethodHead)
		}
	}
	return allow
}

func supportsCopyMove(cleanPath string) bool {
	switch {
	case cleanPath == "" || cleanPath == "/" || cleanPath == ".":
		return false
	case strings.HasPrefix(cleanPath, calendarPrefix+"/"):
		target := parseDAVTarget(cleanPath)
		return target.Valid && target.Domain == davPathCalendar && target.CollectionSegment != ""
	case strings.HasPrefix(cleanPath, addressBookPrefix+"/"):
		target := parseDAVTarget(cleanPath)
		return target.Valid && target.Domain == davPathAddressBook && target.Resource
	default:
		return false
	}
}
