package dav

import (
	"net/http"
	"path"
	"sort"
	"strings"
)

// davAllowMethods lists, in header order, the methods a DAV resource may
// support. allowHeaderForPath removes those the target's kind cannot serve.
var davAllowMethods = []string{"OPTIONS", "HEAD", "GET", "PROPFIND", "PROPPATCH", "MKCOL", "MKCALENDAR", "PUT", "DELETE", "REPORT", "COPY", "MOVE", "LOCK", "UNLOCK", "ACL"}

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
	// The generated birthday calendar is read-only.
	allowKindBirthdayCalendar
	allowKindBirthdayObject
)

// unsupportedMethods are the methods a resource of each kind does not serve,
// which the dispatcher answers 405 and OPTIONS leaves out of Allow. A path
// that may name a resource still to be created keeps the method that creates
// it, because OPTIONS cannot tell without a lookup: a calendar or address book
// path keeps MKCOL or MKCALENDAR, which a nested or misplaced collection is
// refused with RFC 4791's location precondition, and a calendar path keeps PUT,
// which a calendar object put straight into the home is refused with. GET and HEAD have no representation
// to return for a collection, a principal or the service root. The birthday
// calendar's write methods are refused 403 before this table is consulted and
// are left out so a client sees it is read-only.
var unsupportedMethods = map[allowResourceKind][]string{
	allowKindStructure:        {"GET", "HEAD", "PROPPATCH", "MKCOL", "MKCALENDAR", "PUT", "DELETE", "COPY", "MOVE"},
	allowKindCalendarHome:     {"GET", "HEAD", "PROPPATCH", "MKCOL", "PUT", "DELETE", "COPY", "MOVE"},
	allowKindCalendar:         {"GET", "HEAD", "MKCOL", "PUT"},
	allowKindCalendarObject:   {"MKCOL"},
	allowKindAddressBookHome:  {"GET", "HEAD", "PROPPATCH", "MKCOL", "MKCALENDAR", "PUT", "DELETE", "COPY", "MOVE"},
	allowKindAddressBook:      {"GET", "HEAD", "PUT", "DELETE", "COPY", "MOVE"},
	allowKindAddressObject:    {"MKCOL", "MKCALENDAR"},
	allowKindBirthdayCalendar: {"GET", "HEAD", "MKCOL", "MKCALENDAR", "PUT", "DELETE", "COPY", "MOVE", "LOCK", "UNLOCK", "ACL"},
	allowKindBirthdayObject:   {"MKCOL", "MKCALENDAR", "PUT", "DELETE", "COPY", "MOVE", "LOCK", "UNLOCK", "ACL"},
}

func classifyAllowResource(cleanPath string) allowResourceKind {
	switch {
	case cleanPath == "/dav" || cleanPath == "/dav/principals" || strings.HasPrefix(cleanPath, "/dav/principals/"):
		return allowKindStructure
	case cleanPath == calendarPrefix:
		return allowKindCalendarHome
	case cleanPath == addressBookPrefix:
		return allowKindAddressBookHome
	}
	target := parseDAVTarget(cleanPath)
	switch {
	case !target.Valid || target.CollectionSegment == "":
		return allowKindOther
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
	if cleanPath == "/dav" || cleanPath == "/dav/" {
		return "1, 2, 3, access-control, calendar-access, addressbook"
	}
	if h != nil && h.davRegistry().isExtensionPath(cleanPath) {
		return "1, 2, 3, access-control"
	}
	return "1, 2, 3, access-control, calendar-access, addressbook, extended-mkcol"
}

func (h *DavServer) options(w http.ResponseWriter, r *http.Request) {
	cleanPath := ""
	if r != nil {
		cleanPath = path.Clean(r.URL.Path)
	}
	h.logger().Trace("Options", "OPTIONS %s", cleanPath)
	w.Header().Set("Allow", h.allowHeaderForPath(cleanPath))
	w.Header().Set("DAV", h.davHeaderForPath(cleanPath))
	w.WriteHeader(http.StatusNoContent)
}

func (h *DavServer) head(w http.ResponseWriter, r *http.Request) {
	h.get(w, r)
}

func (h *DavServer) allowHeaderForPath(cleanPath string) string {
	return strings.Join(h.allowedMethods(cleanPath), ", ")
}

// allowedMethods lists the methods the resource at cleanPath serves: those its
// kind supports, then the methods extensions register for the path.
func (h *DavServer) allowedMethods(cleanPath string) []string {
	unsupported := make(map[string]struct{})
	for _, method := range unsupportedMethods[classifyAllowResource(cleanPath)] {
		unsupported[method] = struct{}{}
	}
	if !supportsCopyMove(cleanPath) {
		unsupported["COPY"] = struct{}{}
		unsupported["MOVE"] = struct{}{}
	}
	seen := make(map[string]struct{}, len(davAllowMethods))
	allow := make([]string, 0, len(davAllowMethods))
	for _, method := range davAllowMethods {
		if _, skip := unsupported[method]; skip {
			continue
		}
		seen[method] = struct{}{}
		allow = append(allow, method)
	}
	var extensionMethods []string
	if h != nil {
		extensionMethods = h.davRegistry().registeredMethodsForPath(cleanPath)
	}
	sort.Strings(extensionMethods)
	for _, method := range extensionMethods {
		if _, ok := seen[method]; ok {
			continue
		}
		seen[method] = struct{}{}
		allow = append(allow, method)
		if _, ok := seen[http.MethodHead]; method == http.MethodGet && !ok {
			seen[http.MethodHead] = struct{}{}
			allow = append(allow, http.MethodHead)
		}
	}
	return allow
}

func supportsCopyMove(cleanPath string) bool {
	switch {
	case cleanPath == "" || cleanPath == "/" || cleanPath == ".":
		return false
	case strings.HasPrefix(cleanPath, "/dav/calendars/"):
		target := parseDAVTarget(cleanPath)
		return target.Valid && target.Domain == davPathCalendar && target.CollectionSegment != ""
	case strings.HasPrefix(cleanPath, "/dav/addressbooks/"):
		_, _, ok := parseAddressBookResourceSegments(cleanPath)
		return ok
	default:
		return false
	}
}
