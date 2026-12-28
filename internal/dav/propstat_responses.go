package dav

import (
	"strconv"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

func collectionResponse(href, name string) response {
	return response{
		Href:     href,
		Propstat: []propstat{statusOKProp(name, resourceType{Collection: &struct{}{}})},
	}
}

func calendarCollectionResponseWithPrivileges(href, name string, cal store.Calendar, principalHref, syncToken, ctag string, privileges store.CalendarPrivileges) response {
	privileges = privileges.Normalized()
	resp := calendarCollectionPropstatResponse(href, name, cal, principalHref, syncToken, ctag)
	p := &resp.Propstat[0].Prop
	p.CurrentUserPrivilegeSet = calendarCurrentUserPrivilegeSetForCalendar(privileges)
	if !privileges.AllowsAnyWrite() {
		p.CalendarServerReadOnly = &struct{}{}
	}
	return resp
}

// calendarCollectionPropstatResponse builds the live properties every calendar
// collection response carries, leaving the privilege-dependent ones to the
// caller.
func calendarCollectionPropstatResponse(href, name string, cal store.Calendar, principalHref, syncToken, ctag string) response {
	resp := response{
		Href:     href,
		Propstat: []propstat{statusOKPropWithExtras(name, resourceType{Collection: &struct{}{}, Calendar: &struct{}{}}, principalHref, true, false)},
	}
	p := &resp.Propstat[0].Prop
	if syncToken != "" {
		p.SyncToken = syncToken
	}
	if ctag != "" {
		p.CTag = ctag
	}
	if name != "" {
		p.DisplayName = langStringPtr(name, cal.NameLang)
	}
	// A non-nil description is present even when empty; nil means absent. The
	// filter renders present-empty as an empty element and absent as a 404.
	if cal.Description != nil {
		p.CalendarDescription = langStringPtr(*cal.Description, cal.DescriptionLang)
	}
	if cal.Color != nil && *cal.Color != "" {
		p.CalendarColor = cal.Color
	}
	p.CalendarTimezone = calendarTimezoneValue(cal.Timezone)
	p.SupportedCalendarComponentSet = supportedCalendarComponents(cal.SupportedComponents)
	p.SupportedCalendarData = supportedCalendarDataProp()
	p.CalDAVSupportedCollationSet = caldavSupportedCollationSetProp()
	p.ScheduleCalendarTransp = &scheduleCalendarTransp{Opaque: &struct{}{}}

	p.MaxResourceSize = strconv.FormatInt(maxDAVBodyBytes, 10)
	p.MinDateTime = ical.MinDateTime
	p.MaxDateTime = ical.MaxDateTime
	p.MaxInstances = strconv.Itoa(ical.MaxRecurrenceInstances)
	p.MaxAttendeesPerInstance = strconv.Itoa(ical.MaxAttendeesPerInstance)

	return resp
}

func addressBookCollectionResponse(href string, book store.AddressBook, principalHref, syncToken, ctag string) response {
	resp := response{
		Href:     href,
		Propstat: []propstat{statusOKPropWithExtras(book.Label(), resourceType{Collection: &struct{}{}, AddressBook: &struct{}{}}, principalHref, false, true)},
	}
	p := &resp.Propstat[0].Prop
	if syncToken != "" {
		p.SyncToken = syncToken
	}
	if ctag != "" {
		p.CTag = ctag
	}
	if book.DisplayName != nil && *book.DisplayName != "" {
		p.DisplayName = langStringPtr(*book.DisplayName, book.DisplayNameLang)
	}
	if book.Description != nil {
		p.AddressBookDesc = langStringPtr(*book.Description, book.DescriptionLang)
	}
	p.SupportedAddressData = supportedAddressDataProp()
	p.AddressBookMaxResourceSize = strconv.FormatInt(maxDAVBodyBytes, 10)
	p.SupportedCollationSet = supportedCollationSetProp()
	return resp
}

func statusOKProp(name string, rtype resourceType) propstat {
	p := prop{ResourceType: &rtype}
	// A plain name string carries no explicit presence bit, so an empty name
	// is treated as absent (nil), not present-empty. Callers that need an
	// explicit present-empty displayname use SetDisplayName.
	if name != "" {
		p.DisplayName = langStringPtr(name, nil)
	}
	return propstat{Prop: p, Status: httpStatusOK}
}

func statusOKPropWithExtras(name string, rtype resourceType, principalHref string, includeCalendarHome, includeAddressHome bool) propstat {
	p := prop{
		ResourceType:            &rtype,
		CurrentUserPrincipal:    &hrefProp{Href: principalHref},
		CurrentUserPrincipalURL: &hrefProp{Href: principalHref},
	}
	if name != "" {
		p.DisplayName = langStringPtr(name, nil)
	}
	if includeCalendarHome {
		p.CalendarHomeSet = &hrefListProp{Href: []string{calendarPrefix + "/"}}
		p.SupportedReportSet = calendarSupportedReports()
	}
	if includeAddressHome {
		p.AddressbookHomeSet = &hrefListProp{Href: []string{addressBookPrefix + "/"}}
		p.SupportedReportSet = addressbookSupportedReports()
	}
	if !includeCalendarHome && !includeAddressHome {
		p.SupportedReportSet = combinedSupportedReports()
	}
	return propstat{Prop: p, Status: httpStatusOK}
}

func etagProp(etag, data string, lastModified time.Time, calendar bool) propstat {
	// Object resources carry an explicit empty resourcetype so allprop
	// responses keep advertising it (RFC 4918 §15.9).
	propVal := prop{GetETag: "\"" + etag + "\"", GetLastModified: lastModifiedValue(lastModified), ResourceType: &resourceType{}}
	if calendar {
		propVal.CalendarData = cdataString(data)
		propVal.GetContentType = "text/calendar; charset=utf-8"
		// RFC 4791 §7 requires the advertisement on every calendar object
		// resource, however the client reached it, so it is set here, as it is
		// for an address object below, rather than only on the Depth: 0
		// response for the object itself.
		propVal.SupportedReportSet = calendarObjectSupportedReports()
		// §7.5.1: the collations the calendar-query advertised just above
		// honours, which the client needs on the resource it will run it against.
		propVal.CalDAVSupportedCollationSet = caldavSupportedCollationSetProp()
	} else {
		propVal.AddressData = cdataString(data)
		propVal.GetContentType = "text/vcard; charset=utf-8"
		propVal.SupportedReportSet = addressbookObjectSupportedReports()
	}
	return propstat{Prop: propVal, Status: httpStatusOK}
}

func resourceResponse(href string, ps propstat) response {
	return response{Href: href, Propstat: []propstat{ps}}
}

func deletedResponse(href string) response {
	return response{Href: href, Status: httpStatusNotFound}
}
