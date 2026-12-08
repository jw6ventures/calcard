package dav

import (
	"encoding/xml"
	"strings"
	"time"
)

type reportRequest struct {
	XMLName      xml.Name
	Hrefs        []string          `xml:"DAV: href"`
	SyncToken    string            `xml:"DAV: sync-token"`
	Filter       *calFilter        `xml:"urn:ietf:params:xml:ns:caldav filter"`
	TimeRange    *timeRange        `xml:"urn:ietf:params:xml:ns:caldav time-range"`
	CardFilter   *cardFilter       `xml:"urn:ietf:params:xml:ns:carddav filter"`
	CalendarData *calendarDataEl   `xml:"urn:ietf:params:xml:ns:caldav calendar-data"`
	AddressData  *addressDataQuery `xml:"urn:ietf:params:xml:ns:carddav address-data"`
	Prop         *reportProp       `xml:"DAV: prop"`
	Limit        *addressbookLimit `xml:"urn:ietf:params:xml:ns:carddav limit"`
	// SyncLimit is the RFC 6578 §3.7 DAV:limit a sync-collection may carry.
	SyncLimit *syncCollectionLimit `xml:"DAV: limit"`

	// selector and Timezone are filled by the RFC 4791 §9 grammar pass rather
	// than by struct tags: the three property selectors are alternatives the
	// tag decoder cannot distinguish, and CALDAV:timezone has a position in the
	// content model as well as a value. The element is carried here rather than
	// parsed away so the time-range evaluator can validate and use it.
	selector propertySelector
	Timezone string `xml:"-"`
}

// propertySelection is the shared live/dead property model used by PROPFIND
// and REPORT. The two methods add only their method-specific data selectors.
type propertySelection struct {
	DisplayName                   *struct{}  `xml:"DAV: displayname"`
	ResourceType                  *struct{}  `xml:"DAV: resourcetype"`
	GetETag                       *struct{}  `xml:"DAV: getetag"`
	GetContentType                *struct{}  `xml:"DAV: getcontenttype"`
	CalendarDescription           *struct{}  `xml:"urn:ietf:params:xml:ns:caldav calendar-description"`
	CalendarTimezone              *struct{}  `xml:"urn:ietf:params:xml:ns:caldav calendar-timezone"`
	CalendarColor                 *struct{}  `xml:"http://apple.com/ns/ical/ calendar-color"`
	AddressBookDesc               *struct{}  `xml:"urn:ietf:params:xml:ns:carddav addressbook-description"`
	SupportedAddressData          *struct{}  `xml:"urn:ietf:params:xml:ns:carddav supported-address-data"`
	AddressBookMaxResourceSize    *struct{}  `xml:"urn:ietf:params:xml:ns:carddav max-resource-size"`
	SupportedCollationSet         *struct{}  `xml:"urn:ietf:params:xml:ns:carddav supported-collation-set"`
	CalDAVSupportedCollationSet   *struct{}  `xml:"urn:ietf:params:xml:ns:caldav supported-collation-set"`
	SyncToken                     *struct{}  `xml:"DAV: sync-token"`
	CTag                          *struct{}  `xml:"http://calendarserver.org/ns/ getctag"`
	CurrentUserPrincipal          *struct{}  `xml:"DAV: current-user-principal"`
	CurrentUserPrincipalURL       *struct{}  `xml:"DAV: current-user-principal-URL"`
	PrincipalURL                  *struct{}  `xml:"DAV: principal-URL"`
	AlternateURISet               *struct{}  `xml:"DAV: alternate-URI-set"`
	GroupMembership               *struct{}  `xml:"DAV: group-membership"`
	CalendarHomeSet               *struct{}  `xml:"urn:ietf:params:xml:ns:caldav calendar-home-set"`
	AddressbookHomeSet            *struct{}  `xml:"urn:ietf:params:xml:ns:carddav addressbook-home-set"`
	PrincipalAddress              *struct{}  `xml:"urn:ietf:params:xml:ns:carddav principal-address"`
	SupportedReportSet            *struct{}  `xml:"DAV: supported-report-set"`
	SupportedCalendarComponentSet *struct{}  `xml:"urn:ietf:params:xml:ns:caldav supported-calendar-component-set"`
	MaxResourceSize               *struct{}  `xml:"urn:ietf:params:xml:ns:caldav max-resource-size"`
	MinDateTime                   *struct{}  `xml:"urn:ietf:params:xml:ns:caldav min-date-time"`
	MaxDateTime                   *struct{}  `xml:"urn:ietf:params:xml:ns:caldav max-date-time"`
	MaxInstances                  *struct{}  `xml:"urn:ietf:params:xml:ns:caldav max-instances"`
	MaxAttendeesPerInstance       *struct{}  `xml:"urn:ietf:params:xml:ns:caldav max-attendees-per-instance"`
	ScheduleCalendarTransp        *struct{}  `xml:"urn:ietf:params:xml:ns:caldav schedule-calendar-transp"`
	SupportedCalendarData         *struct{}  `xml:"urn:ietf:params:xml:ns:caldav supported-calendar-data"`
	CalendarServerReadOnly        *struct{}  `xml:"http://calendarserver.org/ns/ read-only"`
	CurrentUserPrivilegeSet       *struct{}  `xml:"DAV: current-user-privilege-set"`
	LockDiscovery                 *struct{}  `xml:"DAV: lockdiscovery"`
	SupportedLock                 *struct{}  `xml:"DAV: supportedlock"`
	Owner                         *struct{}  `xml:"DAV: owner"`
	Group                         *struct{}  `xml:"DAV: group"`
	ACLProp                       *struct{}  `xml:"DAV: acl"`
	ACLRestrictions               *struct{}  `xml:"DAV: acl-restrictions"`
	InheritedACLSet               *struct{}  `xml:"DAV: inherited-acl-set"`
	SupportedPrivilegeSet         *struct{}  `xml:"DAV: supported-privilege-set"`
	PrincipalCollectionSet        *struct{}  `xml:"DAV: principal-collection-set"`
	CustomXML                     []xml.Name `xml:",any"`
}

// reportProp captures the prop element in reports for partial retrieval.
type reportProp struct {
	propertySelection
	CalendarData *calendarDataEl   `xml:"urn:ietf:params:xml:ns:caldav calendar-data"`
	AddressData  *addressDataQuery `xml:"urn:ietf:params:xml:ns:carddav address-data"`
}

// calendarRange is the resolved start/end pair CALDAV:expand,
// CALDAV:limit-recurrence-set and CALDAV:limit-freebusy-set share (RFC 4791
// §9.6.5–§9.6.7): an inclusive start, a non-inclusive end, both required.
type calendarRange struct {
	Start time.Time
	End   time.Time
}

// calendarDataEl specifies what calendar data to return (RFC 4791 §9.6). Its
// ATTLIST defaults content-type to text/calendar and version to 2.0, so an
// absent attribute names the same pair an explicit one would. The children are
// read by UnmarshalXML against the §9.6 content model rather than by struct
// tags, which cannot express the sequence or the expand/limit-recurrence-set
// alternation.
type calendarDataEl struct {
	ContentType        *string
	Version            *string
	Comp               *calendarComp
	Expand             *calendarRange
	LimitRecurrenceSet *calendarRange
	LimitFreeBusySet   *calendarRange
	// fault carries a content-model violation out of UnmarshalXML. The decode in
	// report() runs permissively over every REPORT body, so only the §9 grammar
	// pass is entitled to turn one into a rejection.
	fault *reportGrammarFault
}

// calendarComp is the CALDAV:comp selection of RFC 4791 §9.6.1,
// ((allprop | prop*), (allcomp | comp*)).
type calendarComp struct {
	Name    string
	AllProp bool
	Prop    []calendarProp
	AllComp bool
	Comp    []calendarComp
}

// calendarProp is the CALDAV:prop selection of RFC 4791 §9.6.4. NoValue asks
// for the property name, its parameters and a trailing colon with the value
// suppressed.
type calendarProp struct {
	Name    string
	NoValue bool
}

// propfindRequest represents a PROPFIND request body (RFC 4918 Section 9.1). It
// also carries the property selection of a DAV:expand-property REPORT, so both
// run through one property filter.
type propfindRequest struct {
	XMLName      xml.Name
	AllProp      *struct{}          `xml:"DAV: allprop"`
	PropName     *struct{}          `xml:"DAV: propname"`
	Prop         *propfindPropQuery `xml:"DAV: prop"`
	suppressData bool
	// expand and expandXML are set only by DAV:expand-property; expandErr carries
	// the first failure back out, because the filter itself returns no error.
	expand    expandPropertyExpander
	expandXML expandXMLPropertyExpander
	expandErr error
	// selection caches the request-wide half of the property filter.
	selection *propfindSelection
}

// propfindPropQuery is the DAV:prop element of a PROPFIND body.
type propfindPropQuery struct {
	propertySelection
	CalendarData *struct{}         `xml:"urn:ietf:params:xml:ns:caldav calendar-data"`
	AddressData  *addressDataQuery `xml:"urn:ietf:params:xml:ns:carddav address-data"`
}

// calFilter represents a CalDAV calendar-query filter (RFC 4791 Section 9.7)
type calFilter struct {
	CompFilter compFilter `xml:"urn:ietf:params:xml:ns:caldav comp-filter"`
}

// compFilter filters by component type and optionally by time-range. RFC 4791
// §9.7.1 admits no text-match here: text matching is scoped to a property or a
// parameter, never to a whole component.
type compFilter struct {
	Name         string       `xml:"name,attr"`
	IsNotDefined *struct{}    `xml:"urn:ietf:params:xml:ns:caldav is-not-defined"`
	TimeRange    *timeRange   `xml:"urn:ietf:params:xml:ns:caldav time-range"`
	CompFilter   []compFilter `xml:"urn:ietf:params:xml:ns:caldav comp-filter"`
	PropFilter   []propFilter `xml:"urn:ietf:params:xml:ns:caldav prop-filter"`
}

// propFilter filters by property presence and optionally by time-range or
// text-match, each conjoined with every param-filter (RFC 4791 §9.7.2).
type propFilter struct {
	Name         string        `xml:"name,attr"`
	IsNotDefined *struct{}     `xml:"urn:ietf:params:xml:ns:caldav is-not-defined"`
	TimeRange    *timeRange    `xml:"urn:ietf:params:xml:ns:caldav time-range"`
	TextMatch    *textMatch    `xml:"urn:ietf:params:xml:ns:caldav text-match"`
	ParamFilter  []paramFilter `xml:"urn:ietf:params:xml:ns:caldav param-filter"`
}

// paramFilter filters by parameter presence and optionally by text-match
// against that parameter's value (RFC 4791 §9.7.3).
type paramFilter struct {
	Name         string     `xml:"name,attr"`
	IsNotDefined *struct{}  `xml:"urn:ietf:params:xml:ns:caldav is-not-defined"`
	TextMatch    *textMatch `xml:"urn:ietf:params:xml:ns:caldav text-match"`
}

// textMatch is the text-match element the CalDAV and CardDAV filters share.
type textMatch struct {
	Text            string `xml:",chardata"`
	Collation       string `xml:"collation,attr,omitempty"`
	MatchType       string `xml:"match-type,attr,omitempty"`
	NegateCondition string `xml:"negate-condition,attr,omitempty"`

	// Prepared by prepareCardFilter.
	foldedText string
	asciiFold  bool
	matchType  string
	negate     bool
}

type timeRange struct {
	Start string `xml:"start,attr"`
	End   string `xml:"end,attr"`
}

type cardFilter struct {
	Test       string           `xml:"test,attr,omitempty"`
	PropFilter []cardPropFilter `xml:"urn:ietf:params:xml:ns:carddav prop-filter"`

	allOf bool // prepared by prepareCardFilter
}

type cardPropFilter struct {
	Test         string            `xml:"test,attr,omitempty"`
	Name         string            `xml:"name,attr"`
	IsNotDefined *struct{}         `xml:"urn:ietf:params:xml:ns:carddav is-not-defined"`
	TextMatch    *textMatch        `xml:"urn:ietf:params:xml:ns:carddav text-match"`
	ParamFilter  []cardParamFilter `xml:"urn:ietf:params:xml:ns:carddav param-filter"`

	// Prepared by prepareCardFilter.
	target string
	allOf  bool
}

type cardParamFilter struct {
	Name         string     `xml:"name,attr"`
	IsNotDefined *struct{}  `xml:"urn:ietf:params:xml:ns:carddav is-not-defined"`
	TextMatch    *textMatch `xml:"urn:ietf:params:xml:ns:carddav text-match"`

	target string // prepared by prepareCardFilter
}

func (m *textMatch) normalizedCollation() string {
	return strings.ToLower(strings.TrimSpace(m.Collation))
}

func (f *cardPropFilter) normalizedName() string { return strings.ToUpper(strings.TrimSpace(f.Name)) }

func (f *cardParamFilter) normalizedName() string { return strings.ToUpper(strings.TrimSpace(f.Name)) }

type addressDataQuery struct {
	ContentType string            `xml:"content-type,attr,omitempty"`
	Version     string            `xml:"version,attr,omitempty"`
	AllProp     *struct{}         `xml:"urn:ietf:params:xml:ns:carddav allprop"`
	Prop        []addressDataProp `xml:"urn:ietf:params:xml:ns:carddav prop"`
}

type addressDataProp struct {
	Name    string `xml:"name,attr"`
	NoValue string `xml:"novalue,attr,omitempty"`
}

type addressbookLimit struct {
	NResults int `xml:"urn:ietf:params:xml:ns:carddav nresults"`
}

// syncCollectionLimit is the RFC 5323 §5.17 DAV:limit, which RFC 6578 §3.7
// borrows to let a client cap how many changes one sync-collection reports.
type syncCollectionLimit struct {
	NResults int `xml:"DAV: nresults"`
}

type expandPropertyRequest struct {
	XMLName  xml.Name
	Property []expandPropertyElement `xml:"DAV: property"`
}

type expandPropertyElement struct {
	Name      string                  `xml:"name,attr"`
	Namespace string                  `xml:"namespace,attr"`
	Property  []expandPropertyElement `xml:"DAV: property"`
}
