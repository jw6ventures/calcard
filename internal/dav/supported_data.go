package dav

import (
	"github.com/jw6ventures/calcard/internal/store"
)

func supportedCalendarComponents(stored []string) *supportedCalendarComponentSet {
	names := store.SupportedComponentsOrDefault(stored)
	comps := make([]comp, 0, len(names))
	for _, name := range names {
		comps = append(comps, comp{Name: name})
	}
	return &supportedCalendarComponentSet{Comps: comps}
}

// calendarDataVersions and addressDataVersions are the media type versions the
// server advertises in CALDAV:supported-calendar-data (RFC 4791 §5.2.4) and
// CARDDAV:supported-address-data (RFC 6352 §6.2.2). PUT admits exactly what is
// advertised here, so the two cannot drift apart.
var (
	calendarDataVersions = []string{"2.0"}
	addressDataVersions  = []string{"3.0", "4.0"}
)

func supportedCalendarDataProp() *supportedCalendarData {
	types := make([]calendarDataType, 0, len(calendarDataVersions))
	for _, version := range calendarDataVersions {
		types = append(types, calendarDataType{ContentType: "text/calendar", Version: version})
	}
	return &supportedCalendarData{CalendarData: types}
}

func supportedAddressDataProp() *supportedAddressData {
	types := make([]addressDataType, 0, len(addressDataVersions))
	for _, version := range addressDataVersions {
		types = append(types, addressDataType{ContentType: "text/vcard", Version: version})
	}
	return &supportedAddressData{AddressDataType: types}
}
