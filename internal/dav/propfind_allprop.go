package dav

// stripCalendarAllprop removes the CalDAV properties RFC 4791 keeps out of a
// DAV:allprop response. §5.2.1, §5.2.2, §5.2.3, §5.2.4, §5.2.5 through §5.2.9,
// §6.2.1 and §7.5.1 each carry a SHOULD NOT for their property, and the rule is
// absence rather than a 404: allprop returns the properties the server chooses
// to expose that way, so an excluded one simply is not there.
func stripCalendarAllprop(responses []response) {
	for i := range responses {
		for j := range responses[i].Propstat {
			prop := &responses[i].Propstat[j].Prop
			prop.CalendarData = ""
			// §7.5.1 applies wherever the property is defined, and it is defined
			// on calendar object resources as well as on their collections.
			prop.CalDAVSupportedCollationSet = nil
			if prop.ResourceType == nil || prop.ResourceType.Calendar == nil {
				continue
			}
			prop.CalendarDescription = nil
			prop.CalendarTimezone = nil
			prop.SupportedCalendarComponentSet = nil
			prop.SupportedCalendarData = nil
			prop.CalendarHomeSet = nil
			prop.MaxResourceSize = ""
			prop.MinDateTime = ""
			prop.MaxDateTime = ""
			prop.MaxInstances = ""
			prop.MaxAttendeesPerInstance = ""
		}
	}
}

func stripAddressBookAllprop(responses []response) {
	for i := range responses {
		for j := range responses[i].Propstat {
			prop := &responses[i].Propstat[j].Prop
			prop.AddressData = ""
			if prop.ResourceType == nil || prop.ResourceType.AddressBook == nil {
				continue
			}
			prop.AddressBookDesc = nil
			prop.SupportedAddressData = nil
			prop.AddressBookMaxResourceSize = ""
			prop.SupportedCollationSet = nil
		}
	}
}

func stripPrincipalAllprop(responses []response) {
	for i := range responses {
		for j := range responses[i].Propstat {
			prop := &responses[i].Propstat[j].Prop
			if prop.ResourceType == nil || prop.ResourceType.Principal == nil {
				continue
			}
			prop.CalendarHomeSet = nil
			prop.AddressbookHomeSet = nil
		}
	}
}
