package dav

import (
	"encoding/xml"
	"strings"
)

// propfindResourceKind classifies a PROPFIND response so the property table
// can decide, per property, whether the resource defines it (200) or lacks it
// (404).
type propfindResourceKind uint8

const (
	kindGenericCollection propfindResourceKind = 1 << iota
	kindPrincipal
	kindCalendarCollection
	kindAddressBookCollection
	kindCalendarObject
	kindAddressObject
)

const (
	kindCollections = kindGenericCollection | kindPrincipal | kindCalendarCollection | kindAddressBookCollection
	kindObjects     = kindCalendarObject | kindAddressObject
	kindAll         = kindCollections | kindObjects
)

// propfindPropertySpec is one row of the property table: how to recognize the
// property in a request, which resource kinds define it, and how to copy its
// value into a response prop.
type propfindPropertySpec struct {
	// emptyName is the prefixed wire name used when rendering the property
	// as an empty element (404 propstats and propname responses).
	emptyName xml.Name
	requested func(q *propfindPropQuery) bool
	// ok lists the kinds that define the property; every other kind answers
	// 404 per RFC 4918 §9.1.
	ok propfindResourceKind
	// present gates ok kinds: a requested property that is absent from the
	// source moves to the 404 propstat. Presence is an explicit property of the
	// source, independent of the property's value. It is nil only where
	// copyValue always sets a value (DAV:resourcetype) or no kind defines the
	// property; any other row without it would answer an absent property in no
	// propstat at all.
	present func(src *prop) bool
	// alwaysDefined marks a property the server computes for every kind in ok,
	// so a propname response lists its name even though propname skips the
	// value decoration that present depends on (see decorationMaskFor).
	alwaysDefined bool
	// emptyValue, when set, reports that a present property carries an empty
	// value. Such a property is rendered as an empty element in the 200
	// propstat (RFC 4918 §9.1) rather than copied through copyValue, so the
	// three states — absent, present-empty, present-nonempty — are decided
	// explicitly and never by Go's zero values or xml omitempty.
	emptyValue func(src *prop) bool
	// forbidden distinguishes a defined property whose value the current
	// principal may not read from an absent property. RFC 3744 assigns those
	// cases a property-level 403, not a 404.
	forbidden func(src *prop) bool
	// hrefs lists direct DAV:href values. expandValue supplies a compound value
	// whose nested hrefs need the recursive XML expander instead.
	hrefs       func(src *prop) []string
	expandValue func(src *prop) any
	// dataSelector marks CALDAV:calendar-data and CARDDAV:address-data, which
	// a request can suppress and propname never lists.
	dataSelector bool
	copyValue    func(dst, src *prop, q *propfindPropQuery)
}

// standing is the status the property is answered with for a resource of kind
// built as src: 200 where it is defined and present, 403 where the principal
// may not read it, and otherwise 404.
func (s *propfindPropertySpec) standing(src *prop, kind propfindResourceKind, suppressData bool) string {
	switch {
	case s.forbidden != nil && s.forbidden(src):
		return httpStatusForbidden
	case suppressData && s.dataSelector, s.ok&kind == 0, s.present != nil && !s.present(src):
		return httpStatusNotFound
	}
	return httpStatusOK
}

func davName(local string) xml.Name { return xml.Name{Local: local} }

// propfindPrefixNamespaces resolves the wire prefixes emptyName carries back to
// the namespaces a request names them by. The table stores the prefixed form
// because that is what the multistatus declares.
var propfindPrefixNamespaces = map[string]string{
	"d":    namespaceDAV,
	"cal":  namespaceCalDAV,
	"card": namespaceCardDAV,
	"cs":   "http://calendarserver.org/ns/",
	"ical": "http://apple.com/ns/ical/",
}

func (s *propfindPropertySpec) qname() xml.Name {
	prefix, local, found := strings.Cut(s.emptyName.Local, ":")
	if !found {
		return xml.Name{Local: s.emptyName.Local}
	}
	return xml.Name{Space: propfindPrefixNamespaces[prefix], Local: local}
}

func singleHref(p *hrefProp) []string {
	if p == nil || p.Href == "" {
		return nil
	}
	return []string{p.Href}
}

func listHrefs(p *hrefListProp) []string {
	if p == nil {
		return nil
	}
	return p.Href
}

var propfindPropertyTable = []propfindPropertySpec{
	{
		emptyName:  davName("d:displayname"),
		requested:  func(q *propfindPropQuery) bool { return q.DisplayName != nil },
		ok:         kindCollections,
		present:    func(src *prop) bool { return src.DisplayName != nil },
		emptyValue: func(src *prop) bool { return src.DisplayName != nil && *src.DisplayName == "" },
		copyValue:  func(dst, src *prop, _ *propfindPropQuery) { dst.DisplayName = src.DisplayName },
	},
	{
		// RFC 4918 §15.9: resourcetype is defined on every resource; object
		// resources answer with an empty value rather than a 404.
		emptyName: davName("d:resourcetype"),
		requested: func(q *propfindPropQuery) bool { return q.ResourceType != nil },
		ok:        kindAll,
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.ResourceType = src.ResourceType
			if dst.ResourceType == nil {
				dst.ResourceType = &resourceType{}
			}
		},
	},
	{
		emptyName: davName("d:getetag"),
		requested: func(q *propfindPropQuery) bool { return q.GetETag != nil },
		ok:        kindObjects,
		present:   func(src *prop) bool { return src.GetETag != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.GetETag = src.GetETag },
	},
	{
		emptyName: davName("d:getcontenttype"),
		requested: func(q *propfindPropQuery) bool { return q.GetContentType != nil },
		ok:        kindObjects,
		present:   func(src *prop) bool { return src.GetContentType != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.GetContentType = src.GetContentType },
	},
	{
		emptyName: davName("d:getlastmodified"),
		requested: func(q *propfindPropQuery) bool { return q.GetLastModified != nil },
		ok:        kindObjects,
		present:   func(src *prop) bool { return src.GetLastModified != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.GetLastModified = src.GetLastModified },
	},
	{
		// A lock-null member (appendLockNullMembers) has a name and a lock
		// but no stored object, so neither data property is present on it.
		emptyName:    davName("cal:calendar-data"),
		dataSelector: true,
		requested:    func(q *propfindPropQuery) bool { return q.CalendarData != nil },
		ok:           kindCalendarObject,
		present:      func(src *prop) bool { return src.CalendarData != "" },
		copyValue:    func(dst, src *prop, _ *propfindPropQuery) { dst.CalendarData = src.CalendarData },
	},
	{
		emptyName:    davName("card:address-data"),
		dataSelector: true,
		requested:    func(q *propfindPropQuery) bool { return q.AddressData != nil },
		ok:           kindAddressObject,
		present:      func(src *prop) bool { return src.AddressData != "" },
		copyValue: func(dst, src *prop, q *propfindPropQuery) {
			dst.AddressData = cdataString(filterVCardData(string(src.AddressData), q.AddressData))
		},
	},
	{
		emptyName: davName("cal:calendar-description"),
		requested: func(q *propfindPropQuery) bool { return q.CalendarDescription != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.CalendarDescription != nil },
		// A present-empty value still has to carry its xml:lang, so an empty
		// description with a language tag goes through copyValue rather than
		// being rendered as a bare empty element.
		emptyValue: func(src *prop) bool {
			return src.CalendarDescription != nil && src.CalendarDescription.Value == "" && src.CalendarDescription.Lang == ""
		},
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.CalendarDescription = src.CalendarDescription },
	},
	{
		emptyName:  davName("cal:calendar-timezone"),
		requested:  func(q *propfindPropQuery) bool { return q.CalendarTimezone != nil },
		ok:         kindCalendarCollection,
		present:    func(src *prop) bool { return src.CalendarTimezone != nil },
		emptyValue: func(src *prop) bool { return src.CalendarTimezone != nil && *src.CalendarTimezone == "" },
		copyValue:  func(dst, src *prop, _ *propfindPropQuery) { dst.CalendarTimezone = src.CalendarTimezone },
	},
	{
		emptyName:  davName("ical:calendar-color"),
		requested:  func(q *propfindPropQuery) bool { return q.CalendarColor != nil },
		ok:         kindCalendarCollection,
		present:    func(src *prop) bool { return src.CalendarColor != nil },
		emptyValue: func(src *prop) bool { return src.CalendarColor != nil && *src.CalendarColor == "" },
		copyValue:  func(dst, src *prop, _ *propfindPropQuery) { dst.CalendarColor = src.CalendarColor },
	},
	{
		emptyName:  davName("card:addressbook-description"),
		requested:  func(q *propfindPropQuery) bool { return q.AddressBookDesc != nil },
		ok:         kindAddressBookCollection,
		present:    func(src *prop) bool { return src.AddressBookDesc != nil },
		emptyValue: func(src *prop) bool { return src.AddressBookDesc != nil && *src.AddressBookDesc == "" },
		copyValue:  func(dst, src *prop, _ *propfindPropQuery) { dst.AddressBookDesc = src.AddressBookDesc },
	},
	{
		emptyName: davName("card:supported-address-data"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedAddressData != nil },
		ok:        kindAddressBookCollection,
		present:   func(src *prop) bool { return src.SupportedAddressData != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SupportedAddressData = src.SupportedAddressData },
	},
	{
		emptyName: davName("card:max-resource-size"),
		requested: func(q *propfindPropQuery) bool { return q.AddressBookMaxResourceSize != nil },
		ok:        kindAddressBookCollection,
		present:   func(src *prop) bool { return src.AddressBookMaxResourceSize != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.AddressBookMaxResourceSize = src.AddressBookMaxResourceSize
		},
	},
	{
		emptyName: davName("card:supported-collation-set"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedCollationSet != nil },
		ok:        kindAddressBookCollection,
		present:   func(src *prop) bool { return src.SupportedCollationSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SupportedCollationSet = src.SupportedCollationSet },
	},
	{
		// RFC 4791 §7.5.1: defined on every resource that supports a report doing
		// text matching. calendar-query is the only text-matching CalDAV report,
		// and §7 makes it available on calendar object resources as well as on
		// the collections that hold them, so both advertise the collations it
		// honours.
		emptyName: davName("cal:supported-collation-set"),
		requested: func(q *propfindPropQuery) bool { return q.CalDAVSupportedCollationSet != nil },
		ok:        kindCalendarCollection | kindCalendarObject,
		present:   func(src *prop) bool { return src.CalDAVSupportedCollationSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.CalDAVSupportedCollationSet = src.CalDAVSupportedCollationSet
		},
	},
	{
		emptyName: davName("d:sync-token"),
		requested: func(q *propfindPropQuery) bool { return q.SyncToken != nil },
		ok:        kindCalendarCollection | kindAddressBookCollection,
		present:   func(src *prop) bool { return src.SyncToken != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SyncToken = src.SyncToken },
	},
	{
		emptyName: davName("cs:getctag"),
		requested: func(q *propfindPropQuery) bool { return q.CTag != nil },
		ok:        kindCalendarCollection | kindAddressBookCollection,
		present:   func(src *prop) bool { return src.CTag != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.CTag = src.CTag },
	},
	{
		emptyName: davName("d:current-user-principal"),
		hrefs:     func(src *prop) []string { return singleHref(src.CurrentUserPrincipal) },
		requested: func(q *propfindPropQuery) bool { return q.CurrentUserPrincipal != nil },
		ok:        kindCollections,
		present:   func(src *prop) bool { return src.CurrentUserPrincipal != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.CurrentUserPrincipal = src.CurrentUserPrincipal },
	},
	{
		emptyName: davName("d:current-user-principal-URL"),
		hrefs:     func(src *prop) []string { return singleHref(src.CurrentUserPrincipalURL) },
		requested: func(q *propfindPropQuery) bool { return q.CurrentUserPrincipalURL != nil },
		ok:        kindCollections,
		present:   func(src *prop) bool { return src.CurrentUserPrincipalURL != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.CurrentUserPrincipalURL = src.CurrentUserPrincipalURL
		},
	},
	{
		emptyName: davName("d:principal-URL"),
		hrefs:     func(src *prop) []string { return singleHref(src.PrincipalURL) },
		requested: func(q *propfindPropQuery) bool { return q.PrincipalURL != nil },
		ok:        kindPrincipal,
		present:   func(src *prop) bool { return src.PrincipalURL != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.PrincipalURL = src.PrincipalURL },
	},
	{
		emptyName:     davName("d:alternate-URI-set"),
		hrefs:         func(src *prop) []string { return listHrefs(src.AlternateURISet) },
		requested:     func(q *propfindPropQuery) bool { return q.AlternateURISet != nil },
		ok:            kindPrincipal,
		present:       func(src *prop) bool { return src.AlternateURISet != nil },
		alwaysDefined: true,
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.AlternateURISet = src.AlternateURISet },
	},
	{
		emptyName:     davName("d:group-membership"),
		hrefs:         func(src *prop) []string { return listHrefs(src.GroupMembership) },
		requested:     func(q *propfindPropQuery) bool { return q.GroupMembership != nil },
		ok:            kindPrincipal,
		present:       func(src *prop) bool { return src.GroupMembership != nil },
		alwaysDefined: true,
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.GroupMembership = src.GroupMembership },
	},
	{
		emptyName: davName("cal:calendar-home-set"),
		hrefs:     func(src *prop) []string { return listHrefs(src.CalendarHomeSet) },
		requested: func(q *propfindPropQuery) bool { return q.CalendarHomeSet != nil },
		ok:        kindPrincipal,
		present:   func(src *prop) bool { return src.CalendarHomeSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.CalendarHomeSet = src.CalendarHomeSet },
	},
	{
		emptyName: davName("card:addressbook-home-set"),
		hrefs:     func(src *prop) []string { return listHrefs(src.AddressbookHomeSet) },
		requested: func(q *propfindPropQuery) bool { return q.AddressbookHomeSet != nil },
		ok:        kindPrincipal | kindAddressBookCollection,
		present:   func(src *prop) bool { return src.AddressbookHomeSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.AddressbookHomeSet = src.AddressbookHomeSet },
	},
	{
		emptyName: davName("card:principal-address"),
		hrefs:     func(src *prop) []string { return singleHref(src.PrincipalAddress) },
		requested: func(q *propfindPropQuery) bool { return q.PrincipalAddress != nil },
	},
	{
		emptyName: davName("d:supported-report-set"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedReportSet != nil },
		ok:        kindAll,
		present:   func(src *prop) bool { return src.SupportedReportSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SupportedReportSet = src.SupportedReportSet },
	},
	{
		emptyName: davName("cal:supported-calendar-component-set"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedCalendarComponentSet != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.SupportedCalendarComponentSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.SupportedCalendarComponentSet = src.SupportedCalendarComponentSet
		},
	},
	{
		emptyName: davName("cal:max-resource-size"),
		requested: func(q *propfindPropQuery) bool { return q.MaxResourceSize != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.MaxResourceSize != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.MaxResourceSize = src.MaxResourceSize },
	},
	{
		emptyName: davName("cal:min-date-time"),
		requested: func(q *propfindPropQuery) bool { return q.MinDateTime != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.MinDateTime != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.MinDateTime = src.MinDateTime },
	},
	{
		emptyName: davName("cal:max-date-time"),
		requested: func(q *propfindPropQuery) bool { return q.MaxDateTime != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.MaxDateTime != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.MaxDateTime = src.MaxDateTime },
	},
	{
		emptyName: davName("cal:max-instances"),
		requested: func(q *propfindPropQuery) bool { return q.MaxInstances != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.MaxInstances != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.MaxInstances = src.MaxInstances },
	},
	{
		emptyName: davName("cal:max-attendees-per-instance"),
		requested: func(q *propfindPropQuery) bool { return q.MaxAttendeesPerInstance != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.MaxAttendeesPerInstance != "" },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.MaxAttendeesPerInstance = src.MaxAttendeesPerInstance
		},
	},
	{
		emptyName: davName("cal:schedule-calendar-transp"),
		requested: func(q *propfindPropQuery) bool { return q.ScheduleCalendarTransp != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.ScheduleCalendarTransp != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.ScheduleCalendarTransp = src.ScheduleCalendarTransp },
	},
	{
		emptyName: davName("cal:supported-calendar-data"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedCalendarData != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.SupportedCalendarData != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SupportedCalendarData = src.SupportedCalendarData },
	},
	{
		emptyName: davName("cs:read-only"),
		requested: func(q *propfindPropQuery) bool { return q.CalendarServerReadOnly != nil },
		ok:        kindCalendarCollection,
		present:   func(src *prop) bool { return src.CalendarServerReadOnly != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.CalendarServerReadOnly = src.CalendarServerReadOnly },
	},
	{
		// Presence follows the same explicit contract as the other properties:
		// a nil source is absent (404); a non-nil set is present, rendered as a
		// present-empty element when it has zero privilege children (privilege*
		// content model) or as its value otherwise. Producers of applicable
		// resources (see currentUserPrivilegeSetForPath) must supply a non-nil
		// set so the property is never wrongly reported absent.
		//
		// RFC 3744 §5.4: clients discover the privileges they hold from this
		// property, so it is defined on every DAV resource — matching d:acl —
		// not just on calendar collections and principals.
		emptyName:     davName("d:current-user-privilege-set"),
		requested:     func(q *propfindPropQuery) bool { return q.CurrentUserPrivilegeSet != nil },
		ok:            kindAll,
		alwaysDefined: true,
		forbidden:     func(src *prop) bool { return src.currentUserPrivilegesForbidden },
		present:       func(src *prop) bool { return src.CurrentUserPrivilegeSet != nil },
		emptyValue: func(src *prop) bool {
			return src.CurrentUserPrivilegeSet != nil && len(src.CurrentUserPrivilegeSet.Privileges) == 0
		},
		copyValue: func(dst, src *prop, _ *propfindPropQuery) {
			dst.CurrentUserPrivilegeSet = src.CurrentUserPrivilegeSet
		},
	},
	{
		emptyName:     davName("d:lockdiscovery"),
		requested:     func(q *propfindPropQuery) bool { return q.LockDiscovery != nil },
		ok:            kindAll,
		alwaysDefined: true,
		present:       func(src *prop) bool { return src.LockDiscovery != nil },
		expandValue:   func(src *prop) any { return src.LockDiscovery },
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.LockDiscovery = src.LockDiscovery },
	},
	{
		emptyName: davName("d:supportedlock"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedLock != nil },
		ok:        kindAll,
		present:   func(src *prop) bool { return src.SupportedLock != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SupportedLock = src.SupportedLock },
	},
	{
		emptyName:     davName("d:owner"),
		hrefs:         func(src *prop) []string { return singleHref(src.Owner) },
		requested:     func(q *propfindPropQuery) bool { return q.Owner != nil },
		ok:            kindAll,
		alwaysDefined: true,
		present:       func(src *prop) bool { return src.Owner != nil },
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.Owner = src.Owner },
	},
	{
		emptyName:     davName("d:group"),
		hrefs:         func(src *prop) []string { return singleHref(src.Group) },
		requested:     func(q *propfindPropQuery) bool { return q.Group != nil },
		ok:            kindAll,
		present:       func(src *prop) bool { return src.Group != nil },
		alwaysDefined: true,
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.Group = src.Group },
	},
	{
		emptyName:     davName("d:acl"),
		requested:     func(q *propfindPropQuery) bool { return q.ACLProp != nil },
		ok:            kindAll,
		alwaysDefined: true,
		present:       func(src *prop) bool { return src.ACL != nil },
		forbidden:     func(src *prop) bool { return src.aclForbidden },
		expandValue:   func(src *prop) any { return src.ACL },
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.ACL = src.ACL },
	},
	{
		emptyName: davName("d:supported-privilege-set"),
		requested: func(q *propfindPropQuery) bool { return q.SupportedPrivilegeSet != nil },
		ok:        kindAll,
		present:   func(src *prop) bool { return src.SupportedPrivilegeSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.SupportedPrivilegeSet = src.SupportedPrivilegeSet },
	},
	{
		emptyName:     davName("d:acl-restrictions"),
		requested:     func(q *propfindPropQuery) bool { return q.ACLRestrictions != nil },
		ok:            kindAll,
		present:       func(src *prop) bool { return src.ACLRestrictions != nil },
		alwaysDefined: true,
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.ACLRestrictions = src.ACLRestrictions },
	},
	{
		emptyName:     davName("d:inherited-acl-set"),
		hrefs:         func(src *prop) []string { return listHrefs(src.InheritedACLSet) },
		requested:     func(q *propfindPropQuery) bool { return q.InheritedACLSet != nil },
		ok:            kindAll,
		present:       func(src *prop) bool { return src.InheritedACLSet != nil },
		alwaysDefined: true,
		copyValue:     func(dst, src *prop, _ *propfindPropQuery) { dst.InheritedACLSet = src.InheritedACLSet },
	},
	{
		emptyName: davName("d:principal-collection-set"),
		hrefs:     func(src *prop) []string { return listHrefs(src.PrincipalCollectionSet) },
		requested: func(q *propfindPropQuery) bool { return q.PrincipalCollectionSet != nil },
		ok:        kindAll,
		present:   func(src *prop) bool { return src.PrincipalCollectionSet != nil },
		copyValue: func(dst, src *prop, _ *propfindPropQuery) { dst.PrincipalCollectionSet = src.PrincipalCollectionSet },
	},
}
