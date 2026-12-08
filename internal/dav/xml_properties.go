package dav

// hrefProp is a property whose value is a single DAV:href. Where the property
// table marks one expandable, DAV:expand-property substitutes a DAV:response
// per referenced resource (RFC 3253 §3.8); that rendering belongs to the
// property filter, so this type carries only the plain value.
type hrefProp struct {
	Href string `xml:"d:href,omitempty"`
}

type hrefListProp struct {
	Href []string `xml:"d:href"`
}

type supportedReportSet struct {
	Reports []supportedReport `xml:"d:supported-report"`
}

type supportedReport struct {
	Report reportType `xml:"d:report"`
}

type reportType struct {
	CalendarMultiGet           *struct{} `xml:"cal:calendar-multiget,omitempty"`
	CalendarQuery              *struct{} `xml:"cal:calendar-query,omitempty"`
	FreeBusyQuery              *struct{} `xml:"cal:free-busy-query,omitempty"`
	AddressbookMultiGet        *struct{} `xml:"card:addressbook-multiget,omitempty"`
	AddressbookQuery           *struct{} `xml:"card:addressbook-query,omitempty"`
	SyncCollection             *struct{} `xml:"d:sync-collection,omitempty"`
	ExpandProperty             *struct{} `xml:"d:expand-property,omitempty"`
	ACLPrincipalPropSet        *struct{} `xml:"d:acl-principal-prop-set,omitempty"`
	PrincipalMatch             *struct{} `xml:"d:principal-match,omitempty"`
	PrincipalPropertySearch    *struct{} `xml:"d:principal-property-search,omitempty"`
	PrincipalSearchPropertySet *struct{} `xml:"d:principal-search-property-set,omitempty"`
}

type supportedCalendarComponentSet struct {
	Comps []comp `xml:"cal:comp"`
}

type comp struct {
	Name string `xml:"name,attr"`
}

type scheduleCalendarTransp struct {
	Opaque      *struct{} `xml:"cal:opaque,omitempty"`
	Transparent *struct{} `xml:"cal:transparent,omitempty"`
}

type supportedCalendarData struct {
	CalendarData []calendarDataType `xml:"cal:calendar-data"`
}

type calendarDataType struct {
	ContentType string `xml:"content-type,attr"`
	Version     string `xml:"version,attr,omitempty"`
}

type supportedAddressData struct {
	AddressDataType []addressDataType `xml:"card:address-data-type"`
}

type addressDataType struct {
	ContentType string `xml:"content-type,attr"`
	Version     string `xml:"version,attr,omitempty"`
}

type supportedCollationSet struct {
	SupportedCollation []string `xml:"card:supported-collation"`
}

// caldavSupportedCollationSet is the CalDAV CALDAV:supported-collation-set
// (RFC 4791 §9.4). It shares its local name with the CardDAV property but not
// its namespace, so the two carry separate children.
type caldavSupportedCollationSet struct {
	SupportedCollation []string `xml:"cal:supported-collation"`
}
