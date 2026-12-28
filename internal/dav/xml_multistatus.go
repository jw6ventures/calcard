package dav

import (
	"encoding/xml"
	"iter"
)

// XML response models and helpers for DAV PROPFIND/REPORT responses.

const (
	namespaceDAV     = "DAV:"
	namespaceCalDAV  = "urn:ietf:params:xml:ns:caldav"
	namespaceCardDAV = "urn:ietf:params:xml:ns:carddav"
)

type multistatus struct {
	XMLName   xml.Name   `xml:"d:multistatus"`
	XmlnsD    string     `xml:"xmlns:d,attr"`
	XmlnsC    string     `xml:"xmlns:cal,attr"`
	XmlnsA    string     `xml:"xmlns:card,attr"`
	XmlnsCS   string     `xml:"xmlns:cs,attr,omitempty"`
	XmlnsICAL string     `xml:"xmlns:ical,attr,omitempty"`
	Response  []response `xml:"d:response"`
	// SyncToken trails the responses because encoding/xml emits fields in
	// declaration order and RFC 6578 §6.4 sequences the element model as
	// (response*, responsedescription?, sync-token?).
	SyncToken string `xml:"d:sync-token,omitempty"`
}

type response struct {
	Href     string         `xml:"d:href"`
	Propstat []propstat     `xml:"d:propstat,omitempty"`
	Status   string         `xml:"d:status,omitempty"`
	Error    *responseError `xml:"d:error,omitempty"`
}

type responseError struct {
	NumberOfMatchesWithinLimits    *struct{} `xml:"d:number-of-matches-within-limits,omitempty"`
	SupportedAddressDataConversion *struct{} `xml:"card:supported-address-data-conversion,omitempty"`
}

// propstatError is the RFC 4918 §16 DAV:error where a condition applies to
// particular properties rather than to the resource: in a 207 the element goes
// inside the propstat carrying those properties, since a multistatus has no
// top-level error to put it in.
type propstatError struct {
	CannotModifyProtectedProperty *struct{} `xml:"d:cannot-modify-protected-property,omitempty"`
	ValidResourceType             *struct{} `xml:"d:valid-resourcetype,omitempty"`
}

// propstat follows the RFC 4918 §14.22 content model
// (prop, status, error?, responsedescription?), so the field order is the
// element order on the wire.
type propstat struct {
	Prop prop `xml:"d:prop"`
	// PropNames renders the prop element as a list of empty property
	// elements instead of Prop, for propstats that carry names without
	// values: propname responses, 404 propstats, and the results of PROPPATCH
	// and MKCOL.
	PropNames []xml.Name `xml:"-"`
	// requested follows PropNames with the request-wide names a property
	// filter answers here. It is a pointer so that a response answering none
	// of them shares one value with every other such response, and so that
	// propstat, which every response allocates, stays in its size class.
	requested *requestedNames
	Status    string         `xml:"d:status"`
	Error     *propstatError `xml:"d:error,omitempty"`
}

// requestedNames is a request-wide list of property names less the entries
// one response answers elsewhere. The list is shared by every response to the
// request and never written through, so a response holds only its own skips
// and its cost does not grow with the length of the request.
type requestedNames struct {
	all []xml.Name
	// skip holds ascending indexes into all.
	skip []int
}

func (n *requestedNames) len() int {
	if n == nil {
		return 0
	}
	return len(n.all) - len(n.skip)
}

// names yields the propstat's empty property elements in document order.
func (p propstat) names() iter.Seq[xml.Name] {
	return func(yield func(xml.Name) bool) {
		for _, name := range p.PropNames {
			if !yield(name) {
				return
			}
		}
		if p.requested == nil {
			return
		}
		skip := p.requested.skip
		for i, name := range p.requested.all {
			if len(skip) > 0 && skip[0] == i {
				skip = skip[1:]
				continue
			}
			if !yield(name) {
				return
			}
		}
	}
}

func (p propstat) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if len(p.PropNames) == 0 && p.requested.len() == 0 {
		type propstatNoMarshal propstat
		return e.EncodeElement(propstatNoMarshal(p), start)
	}
	if err := e.EncodeToken(start); err != nil {
		return err
	}
	propStart := xml.StartElement{Name: xml.Name{Local: "d:prop"}}
	if err := e.EncodeToken(propStart); err != nil {
		return err
	}
	for name := range p.names() {
		el := xml.StartElement{Name: wirePropertyName(name)}
		if err := e.EncodeToken(el); err != nil {
			return err
		}
		if err := e.EncodeToken(el.End()); err != nil {
			return err
		}
	}
	if err := e.EncodeToken(propStart.End()); err != nil {
		return err
	}
	if err := e.EncodeElement(p.Status, xml.StartElement{Name: xml.Name{Local: "d:status"}}); err != nil {
		return err
	}
	if p.Error != nil {
		if err := e.EncodeElement(p.Error, xml.StartElement{Name: xml.Name{Local: "d:error"}}); err != nil {
			return err
		}
	}
	return e.EncodeToken(start.End())
}

func wirePropertyName(name xml.Name) xml.Name {
	prefixes := map[string]string{
		"DAV:":                           "d",
		"urn:ietf:params:xml:ns:caldav":  "cal",
		"urn:ietf:params:xml:ns:carddav": "card",
		"http://calendarserver.org/ns/":  "cs",
		"http://apple.com/ns/ical/":      "ical",
	}
	if prefix := prefixes[name.Space]; prefix != "" {
		return xml.Name{Local: prefix + ":" + name.Local}
	}
	return name
}

type prop struct {
	// DisplayName, CalendarDescription, and AddressBookDesc are pointers so the
	// property filter can distinguish three states explicitly (RFC 4918 §9.1):
	// nil = absent (404), an empty value = present-empty (200 empty element),
	// and a non-empty value = present (200). Presence must not be
	// inferred from a Go zero value.
	DisplayName                    *langString                    `xml:"d:displayname,omitempty"`
	ResourceType                   *resourceType                  `xml:"d:resourcetype,omitempty"`
	GetETag                        string                         `xml:"d:getetag,omitempty"`
	GetContentType                 string                         `xml:"d:getcontenttype,omitempty"`
	GetLastModified                string                         `xml:"d:getlastmodified,omitempty"`
	CalendarData                   cdataString                    `xml:"cal:calendar-data,omitempty"`
	AddressData                    cdataString                    `xml:"card:address-data,omitempty"`
	CalendarDescription            *langString                    `xml:"cal:calendar-description,omitempty"`
	CalendarTimezone               *string                        `xml:"cal:calendar-timezone,omitempty"`
	CalendarColor                  *string                        `xml:"ical:calendar-color,omitempty"`
	AddressBookDesc                *langString                    `xml:"card:addressbook-description,omitempty"`
	SupportedAddressData           *supportedAddressData          `xml:"card:supported-address-data,omitempty"`
	AddressBookMaxResourceSize     string                         `xml:"card:max-resource-size,omitempty"`
	SupportedCollationSet          *supportedCollationSet         `xml:"card:supported-collation-set,omitempty"`
	CalDAVSupportedCollationSet    *caldavSupportedCollationSet   `xml:"cal:supported-collation-set,omitempty"`
	SyncToken                      string                         `xml:"d:sync-token,omitempty"`
	CTag                           string                         `xml:"cs:getctag,omitempty"`
	CurrentUserPrincipal           *hrefProp                      `xml:"d:current-user-principal,omitempty"`
	CurrentUserPrincipalURL        *hrefProp                      `xml:"d:current-user-principal-URL,omitempty"`
	PrincipalURL                   *hrefProp                      `xml:"d:principal-URL,omitempty"`
	AlternateURISet                *hrefListProp                  `xml:"d:alternate-URI-set,omitempty"`
	GroupMembership                *hrefListProp                  `xml:"d:group-membership,omitempty"`
	CalendarHomeSet                *hrefListProp                  `xml:"cal:calendar-home-set,omitempty"`
	AddressbookHomeSet             *hrefListProp                  `xml:"card:addressbook-home-set,omitempty"`
	PrincipalAddress               *hrefProp                      `xml:"card:principal-address,omitempty"`
	SupportedReportSet             *supportedReportSet            `xml:"d:supported-report-set,omitempty"`
	SupportedCalendarComponentSet  *supportedCalendarComponentSet `xml:"cal:supported-calendar-component-set,omitempty"`
	MaxResourceSize                string                         `xml:"cal:max-resource-size,omitempty"`
	MinDateTime                    string                         `xml:"cal:min-date-time,omitempty"`
	MaxDateTime                    string                         `xml:"cal:max-date-time,omitempty"`
	MaxInstances                   string                         `xml:"cal:max-instances,omitempty"`
	MaxAttendeesPerInstance        string                         `xml:"cal:max-attendees-per-instance,omitempty"`
	ScheduleCalendarTransp         *scheduleCalendarTransp        `xml:"cal:schedule-calendar-transp,omitempty"`
	SupportedCalendarData          *supportedCalendarData         `xml:"cal:supported-calendar-data,omitempty"`
	CalendarServerReadOnly         *struct{}                      `xml:"cs:read-only,omitempty"`
	CurrentUserPrivilegeSet        *currentUserPrivilegeSet       `xml:"d:current-user-privilege-set,omitempty"`
	LockDiscovery                  *lockDiscoveryProp             `xml:"d:lockdiscovery,omitempty"`
	SupportedLock                  *supportedLockProp             `xml:"d:supportedlock,omitempty"`
	Owner                          *hrefProp                      `xml:"d:owner,omitempty"`
	Group                          *hrefProp                      `xml:"d:group,omitempty"`
	ACL                            *aclProp                       `xml:"d:acl,omitempty"`
	ACLRestrictions                *aclRestrictionsProp           `xml:"d:acl-restrictions,omitempty"`
	InheritedACLSet                *hrefListProp                  `xml:"d:inherited-acl-set,omitempty"`
	SupportedPrivilegeSet          *supportedPrivilegeSetProp     `xml:"d:supported-privilege-set,omitempty"`
	PrincipalCollectionSet         *hrefListProp                  `xml:"d:principal-collection-set,omitempty"`
	CustomXML                      []XMLProperty                  `xml:",any,omitempty"`
	aclForbidden                   bool
	currentUserPrivilegesForbidden bool
}

func (p *prop) setCustomXMLProperty(property XMLProperty) {
	for i := range p.CustomXML {
		if p.CustomXML[i].Name == property.Name {
			p.CustomXML[i] = property
			return
		}
	}
	p.CustomXML = append(p.CustomXML, property)
}

func (p prop) customXMLProperty(name xml.Name) (XMLProperty, bool) {
	for _, property := range p.CustomXML {
		if property.Name == name {
			return property, true
		}
	}
	return XMLProperty{}, false
}

func (p XMLProperty) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	start.Name = p.Name
	if p.Value == nil {
		if err := enc.EncodeToken(start); err != nil {
			return err
		}
		return enc.EncodeToken(start.End())
	}
	return enc.EncodeElement(p.Value, start)
}

// langString is a text property value that carries the xml:lang attribute it
// was stored with. RFC 4918 §4.3 requires a server to return the language of a
// property value that was set with one, so the attribute travels with the value
// instead of being reconstructed from the request.
//
// The attribute name is spelled as a prefixed local name, matching the rest of
// this file: encoding/xml writes it verbatim, whereas an xml.Name carrying the
// "xml" namespace would make the encoder invent an xmlns declaration for it.
type langString struct {
	Value string
	Lang  string
}

func (l langString) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	return enc.EncodeElement(l.Value, withLangAttr(start, l.Lang))
}

// bareEmpty reports whether l is present with neither a value nor a language,
// which an empty element says in full.
func (l *langString) bareEmpty() bool {
	return l != nil && l.Value == "" && l.Lang == ""
}

// withLangAttr is start declaring lang as its xml:lang, unless lang is empty.
func withLangAttr(start xml.StartElement, lang string) xml.StartElement {
	if lang != "" {
		start.Attr = append(start.Attr, xml.Attr{Name: xml.Name{Local: "xml:lang"}, Value: lang})
	}
	return start
}

// langStringPtr builds a present property value; a nil lang means the value
// carries no language tag.
func langStringPtr(value string, lang *string) *langString {
	result := langString{Value: value}
	if lang != nil {
		result.Lang = *lang
	}
	return &result
}

func stringPtr(v string) *string {
	return &v
}

type resourceType struct {
	Collection  *struct{} `xml:"d:collection,omitempty"`
	Calendar    *struct{} `xml:"cal:calendar,omitempty"`
	AddressBook *struct{} `xml:"card:addressbook,omitempty"`
	Principal   *struct{} `xml:"d:principal,omitempty"`
}
