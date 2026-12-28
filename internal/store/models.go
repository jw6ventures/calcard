package store

import (
	"strings"
	"time"
)

// User represents a person authenticated via OAuth.
type User struct {
	ID                    int64
	OAuthSubject          string
	PrimaryEmail          string
	FullName              string
	FirstName             string
	CreatedAt             time.Time
	LastLoginAt           time.Time
	OnboardingCompletedAt *time.Time
	// WeekStart is the weekday the user's calendar grids open on.
	WeekStart time.Weekday
}

// DisplayName returns the OAuth full name, falling back to the login email.
func (u User) DisplayName() string {
	if name := strings.TrimSpace(u.FullName); name != "" {
		return name
	}
	return u.PrimaryEmail
}

// GreetingName returns the user's first name when the OAuth provider supplies it.
func (u User) GreetingName() string {
	if name := strings.TrimSpace(u.FirstName); name != "" {
		return name
	}
	return u.DisplayName()
}

// ReferenceName includes the email when a full name is available so users with
// the same name remain distinguishable in sharing controls.
func (u User) ReferenceName() string {
	name := u.DisplayName()
	if name == u.PrimaryEmail || u.PrimaryEmail == "" {
		return name
	}
	return name + " (" + u.PrimaryEmail + ")"
}

// Calendar is a CalDAV calendar belonging to a user.
type Calendar struct {
	ID     int64
	UserID int64
	Name   string
	// NameLang is the xml:lang of Name as DAV:displayname, as DescriptionLang
	// is Description's.
	NameLang *string
	Slug     *string
	// Description and DescriptionLang carry the CALDAV:calendar-description
	// value together with the xml:lang RFC 4918 section 4.3 requires a server to
	// return with it. A nil DescriptionLang means the value has no language tag.
	Description     *string
	DescriptionLang *string
	Timezone        *string
	Color           *string
	// SupportedComponents lists the component names this collection accepts, as
	// set by MKCALENDAR. Nil means the collection carries no restriction of its
	// own and the server default applies.
	SupportedComponents []string
	CTag                int64
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// DefaultSupportedCalendarComponents is the component set a calendar collection
// accepts when MKCALENDAR set none of its own. VTIMEZONE is deliberately
// absent: RFC 4791 Section 5.2.3 admits it only from a server that stores
// VTIMEZONE-only calendar object resources, which CalCard does not.
var DefaultSupportedCalendarComponents = []string{"VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY"}

// SupportedComponentsOrDefault returns the component names a collection
// accepts. A nil stored set means the collection carries no restriction of its
// own, which RFC 4791 Section 5.2.3 makes the meaning of an absent
// CALDAV:supported-calendar-component-set, so the server default applies. An
// empty non-nil set is a restriction that names nothing and is left as it is.
func SupportedComponentsOrDefault(stored []string) []string {
	if stored == nil {
		return DefaultSupportedCalendarComponents
	}
	return stored
}

// AcceptsComponent reports whether this collection admits a calendar object
// resource carrying the named top-level component. It lives on the model rather
// than in one package because the DAV handlers and the UI both write into these
// collections, and a restriction only one of them enforces is not a restriction.
func (c Calendar) AcceptsComponent(name string) bool {
	for _, allowed := range SupportedComponentsOrDefault(c.SupportedComponents) {
		if strings.EqualFold(allowed, name) {
			return true
		}
	}
	return false
}

// CalendarProperties is the mutable live-property set of a calendar collection,
// as PROPPATCH may rewrite it.
type CalendarProperties struct {
	Name            string
	NameLang        *string
	Description     *string
	DescriptionLang *string
	Timezone        *string
	Color           *string
}

// Properties is the calendar's mutable live-property set.
func (c Calendar) Properties() CalendarProperties {
	return CalendarProperties{Name: c.Name, NameLang: c.NameLang, Description: c.Description, DescriptionLang: c.DescriptionLang, Timezone: c.Timezone, Color: c.Color}
}

// CalendarPatchBase is the calendar state a property patch was derived from.
// The patch writes its properties back only while Properties are still the
// stored ones, so it never reverts a property write committed meanwhile; a
// member write leaves them alone. UpdatedAt, when set, pins the whole
// calendar as well, as a request whose preconditions were evaluated against
// its sync token or modification date needs: any write moving it, a member's
// included, fails the patch.
type CalendarPatchBase struct {
	Properties CalendarProperties
	UpdatedAt  *time.Time
}

// AddressBookProperties is the mutable live-property set of an address book, as
// PROPPATCH may rewrite it: never its name, the URL segment it answers at. A
// nil language means the value has no language tag.
type AddressBookProperties struct {
	DisplayName     *string
	DisplayNameLang *string
	Description     *string
	DescriptionLang *string
}

// Properties is the address book's mutable live-property set.
func (b AddressBook) Properties() AddressBookProperties {
	return AddressBookProperties{DisplayName: b.DisplayName, DisplayNameLang: b.DisplayNameLang, Description: b.Description, DescriptionLang: b.DescriptionLang}
}

// AddressBookPatchBase is CalendarPatchBase for an address book.
type AddressBookPatchBase struct {
	Properties AddressBookProperties
	UpdatedAt  *time.Time
}

// CalendarPrivileges captures the effective collection privileges available to the current user.
type CalendarPrivileges struct {
	Read            bool `json:"read"`
	ReadFreeBusy    bool `json:"readFreeBusy"`
	Write           bool `json:"write"`
	WriteContent    bool `json:"writeContent"`
	WriteProperties bool `json:"writeProperties"`
	Bind            bool `json:"bind"`
	Unbind          bool `json:"unbind"`
}

func (p CalendarPrivileges) Normalized() CalendarPrivileges {
	p.Write = p.WriteContent && p.WriteProperties && p.Bind && p.Unbind
	return p
}

func (p CalendarPrivileges) HasAny() bool {
	return p.Read || p.ReadFreeBusy || p.Write || p.WriteContent || p.WriteProperties || p.Bind || p.Unbind
}

func (p CalendarPrivileges) Allows(privilege string) bool {
	p = p.Normalized()
	switch privilege {
	case "read":
		return p.Read
	case "read-free-busy":
		return p.ReadFreeBusy
	case "write":
		return p.Write
	case "write-content":
		return p.WriteContent
	case "write-properties":
		return p.WriteProperties
	case "bind":
		return p.Bind
	case "unbind":
		return p.Unbind
	default:
		return false
	}
}

func (p CalendarPrivileges) AllowsEventEditing() bool {
	p = p.Normalized()
	return p.Write || (p.WriteContent && p.Bind && p.Unbind)
}

func (p CalendarPrivileges) AllowsAnyWrite() bool {
	p = p.Normalized()
	return p.Write || p.WriteContent || p.WriteProperties || p.Bind || p.Unbind
}

func FullCalendarPrivileges() CalendarPrivileges {
	return CalendarPrivileges{
		Read:            true,
		ReadFreeBusy:    true,
		Write:           true,
		WriteContent:    true,
		WriteProperties: true,
		Bind:            true,
		Unbind:          true,
	}
}

// CalendarAccess wraps a calendar with context about how the current user can access it.
type CalendarAccess struct {
	Calendar
	OwnerEmail         string
	Shared             bool
	Editor             bool
	Privileges         CalendarPrivileges
	PrivilegesResolved bool
}

func (c CalendarAccess) EffectivePrivileges() CalendarPrivileges {
	if c.PrivilegesResolved || c.Privileges.HasAny() {
		return c.Privileges.Normalized()
	}
	if !c.Shared {
		return FullCalendarPrivileges()
	}
	if c.Editor {
		return FullCalendarPrivileges()
	}
	return CalendarPrivileges{Read: true, ReadFreeBusy: true}
}

// Event stores raw iCalendar payload and metadata.
type Event struct {
	ID            int64
	CalendarID    int64
	UID           string
	ResourceName  string
	RawICAL       string
	ETag          string
	Summary       *string
	Description   *string
	Location      *string
	DTStart       *time.Time
	DTEnd         *time.Time
	AllDay        bool
	LastModified  time.Time
	WriteMetadata *EventWriteMetadata

	// BodySize is the octet length of the stored RawICAL. Only the metadata
	// reads -- ListMetadataForCalendarPageAfter, ListMetadataByResourceNames
	// and ListChangesAfter -- set it, and they leave RawICAL empty, so a caller
	// can size the reads of the bodies it then needs.
	BodySize int
}

// EventWriteMetadata contains fields derived from RawICAL during validation.
// DAV callers can provide it to avoid reparsing an already-analyzed payload;
// other callers may omit it and use the repository's parsing fallback.
type EventWriteMetadata struct {
	Summary         *string
	Description     *string
	Location        *string
	DTStart         *time.Time
	DTEnd           *time.Time
	AllDay          bool
	RecurrenceStart *time.Time
	RecurrenceUntil *time.Time
}

// EventFilter narrows ListForCalendarFiltered. Zero-value fields are ignored,
// so an empty filter returns every event in the calendar (ordered by start).
// All set fields are ANDed together; Query matches any of the text fields.
type EventFilter struct {
	Start       *time.Time // include events ending at or after Start
	End         *time.Time // include events starting at or before End
	Title       string     // case-insensitive substring match on summary
	Description string     // case-insensitive substring match on description
	Location    string     // case-insensitive substring match on location
	Query       string     // case-insensitive substring across summary/description/location
	Limit       int        // maximum rows to return; <= 0 means no limit
	Offset      int        // rows to skip, for pagination
}

// IsZero reports whether the filter neither constrains nor paginates results.
func (f EventFilter) IsZero() bool {
	return f.Start == nil && f.End == nil &&
		f.Title == "" && f.Description == "" && f.Location == "" && f.Query == "" &&
		f.Limit <= 0 && f.Offset == 0
}

// HasPredicate reports whether the filter constrains results by date or text,
// as opposed to only paginating with Limit/Offset. Pagination-only filters must
// preserve the ListForCalendar ordering (last_modified DESC), so callers route
// them differently from filters that narrow the result set.
func (f EventFilter) HasPredicate() bool {
	return f.Start != nil || f.End != nil ||
		f.Title != "" || f.Description != "" || f.Location != "" || f.Query != ""
}

// AddressBook belongs to a user for CardDAV. Name is its identity: the URL
// segment it answers at, unique per user. DisplayName is the label a client
// gave it (DAV:displayname), stored apart from Name so that setting it never
// moves the book; nil when none was given.
type AddressBook struct {
	ID          int64
	UserID      int64
	Name        string
	DisplayName *string
	// DisplayNameLang and DescriptionLang are the xml:lang of the property
	// each names, as Calendar.DescriptionLang is; nil means none.
	DisplayNameLang *string
	Description     *string
	DescriptionLang *string
	CTag            int64
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// Label is the name the book is shown by: its display name, or its name
// when it has none.
func (b AddressBook) Label() string {
	if b.DisplayName != nil {
		return *b.DisplayName
	}
	return b.Name
}

// MaxIdentifierOctets bounds a UID or resource name. Both are keys of unique
// btree indexes, and PostgreSQL refuses an index entry larger than about a
// third of an 8 KB page (2704 octets) after compression; 1 KB leaves room for
// the collection id and the derived ACL path beside it, and is far longer
// than any identifier a client generates.
const MaxIdentifierOctets = 1024

// maxDisplayNameOctets bounds the indexed display_name column. It is derived
// from FN for sorting and search, so a longer FN is kept whole in the card
// and only the column is cut.
const maxDisplayNameOctets = 1024

// NoYearBirthdayYear is the year a birthday written without one (--MM-DD) is
// stored under. It is a leap year, so February 29 survives the round trip.
const NoYearBirthdayYear = 4

// legacyNoYearBirthdayYear marks a year-less birthday in rows the v1.2.0
// migration has not rewritten; scanContact reads it as NoYearBirthdayYear.
const legacyNoYearBirthdayYear = 1

// Contact stores raw vCard payload and metadata. A Birthday in
// NoYearBirthdayYear has no year of its own.
type Contact struct {
	ID            int64
	AddressBookID int64
	UID           string
	ResourceName  string
	RawVCard      string
	ETag          string
	DisplayName   *string
	PrimaryEmail  *string
	Birthday      *time.Time
	LastModified  time.Time

	// BodySize is the octet length of the stored RawVCard, set only by the
	// metadata reads, which leave RawVCard empty (see Event.BodySize).
	BodySize int
}

// ContactFilter narrows ListForBookFiltered. Zero-value fields are ignored, so
// an empty filter returns every contact in the address book (ordered by name).
// All set fields are ANDed together; Query matches either text field.
type ContactFilter struct {
	Name   string // case-insensitive substring match on display name
	Email  string // case-insensitive substring match on primary email
	Query  string // case-insensitive substring across display name/email
	Limit  int    // maximum rows to return; <= 0 means no limit
	Offset int    // rows to skip, for pagination
}

// IsZero reports whether the filter neither constrains nor paginates results.
func (f ContactFilter) IsZero() bool {
	return f.Name == "" && f.Email == "" && f.Query == "" && f.Limit <= 0 && f.Offset == 0
}

// AppPassword is a per-client credential for DAV access.
type AppPassword struct {
	ID              int64
	UserID          int64
	Label           string
	TokenHash       string
	DigestMD5HA1    *string
	DigestSHA256HA1 *string
	CreatedAt       time.Time
	ExpiresAt       *time.Time
	RevokedAt       *time.Time
	LastUsedAt      *time.Time
}

// DeletedResource tracks tombstones for sync reporting.
type DeletedResource struct {
	ID           int64
	ResourceType string // "event" or "contact"
	CollectionID int64
	UID          string
	ResourceName string
	DeletedAt    time.Time
	// DenyingACL is the ACL a contact held when it was deleted, in ACE order,
	// recorded only when some entry of it denied a privilege.
	DenyingACL []ACLEntry
}

// Session represents a database-backed user session.
type Session struct {
	ID         string
	UserID     int64
	UserAgent  *string
	IPAddress  *string
	CreatedAt  time.Time
	ExpiresAt  time.Time
	LastSeenAt time.Time
}

// Lock represents a WebDAV lock on a resource (RFC 4918).
type Lock struct {
	ID             int64
	Token          string
	ResourcePath   string
	UserID         int64
	LockScope      string
	LockType       string
	Depth          string
	OwnerInfo      string
	TimeoutSeconds int
	CreatedAt      time.Time
	ExpiresAt      time.Time

	// These transient fields bind lock creation to the state authorized by the
	// DAV layer. They are not persisted in the locks table.
	ExpectedTargetExists  *bool
	ExpectedCollection    string
	ExpectedCollectionID  int64
	ExpectedResourceState *DAVResourceState
	// ExpectedAbsentMember is a member name that would take the Request-URI
	// from the resource it resolved to: the URL's own name when it resolved
	// to a legacy member stored under another, or its legacy name when it
	// names an absent member. The URL names the lock's resource only while
	// no member of ExpectedCollectionID has this name.
	ExpectedAbsentMember string
}

// LockPrecondition captures one write target whose active locks must be
// satisfied inside the same transaction that performs the write.
//
// RequiredTokens are lock tokens a request's If header held through (RFC 4918
// §10.4): each must still name an active lock whose scope includes
// ResourcePath, read through LookupPaths, or the write fails with
// ErrLockTokenWithdrawn and writes nothing. They may name other principals'
// locks: they never let a write through a lock, only keep one from committing
// once a lock its header relied on is gone. ForbiddenTokens are the tokens
// the list held through by ruling them out with Not: the write fails the same
// way once one of them names such a lock, as one moved onto the resource does.
// A nonzero ForbiddenOwner restricts that to the locks of that user, the only
// ones the list could match on a resource whose other locks are concealed
// from the requester.
//
// A ReadOnly precondition is about a resource the request relied on rather
// than one it writes (NewLockTokenRequirement): the transaction holds its path
// shared, against the exclusive path lock an UNLOCK of a lock covering it
// takes, and the write-lock rules do not apply to it, so no lock on it refuses
// the write.
//
// StatePin, when set, is the state of the resource at ResourcePath that the
// If header list matched besides its lock tokens: the write fails with
// ErrLockTokenWithdrawn once that state has changed, as it does when one of
// RequiredTokens is withdrawn. The transaction's shared hold on the path, and
// on the address books a derived state is pinned through, keeps any DAV write
// to them, which holds its collection exclusively, from changing it before
// the commit.
//
// Binding, when set, is how the URL the If header list was evaluated
// against, its tag or the Request-URI, named the resource at ResourcePath:
// the write fails the same way once that URL names another resource, or
// none, unless both are concealed from the requester alike
// (URLBinding.Concealed).
//
// Visibility, when set, is whether the requester could read the resource at
// ResourcePath as the list was evaluated: the write fails the same way once
// an ACL change committed since decides otherwise.
type LockPrecondition struct {
	ResourcePath    string
	LookupPaths     []string
	Tokens          []string
	RequiredTokens  []string
	ForbiddenTokens []string
	ForbiddenOwner  int64
	ReadOnly        bool
	StatePin        *ResourceStatePin
	Binding         *URLBinding
	Visibility      *VisibilityPin
}

// URLBinding is how a URL named a calendar or address book, or a member of
// one, for UserID. A collection segment that is not an ID names a collection
// by slug or name, and a member segment can reach a member stored under a
// legacy name while none has its own, so a collection renamed, another taking
// the segment, or a member created under the URL's own name or removed from
// it leaves the URL naming another resource than the one an If header list
// was evaluated against.
type URLBinding struct {
	// Kind is CollectionKindCalendar or CollectionKindAddressBook.
	Kind   string
	UserID int64
	// Segment is the URL's collection segment when it is not an ID, and
	// CollectionID the collection it named, 0 for none. An empty Segment
	// leaves the collection unchecked.
	Segment      string
	CollectionID int64
	// MemberNames are the stored names the URL's member segment reaches, in
	// the order they are tried, and Member the one it named: the first of them
	// a member is stored under, or MemberFallback when none is. Empty when the
	// URL names a collection or its member segment has no legacy reading.
	MemberNames    []string
	MemberFallback string
	Member         string
	// Concealed, when set, records that the requester could not read Member
	// and that the list matched only entity tags of it, which no member
	// concealed from them matches: for each other name of MemberNames and
	// MemberFallback, a pin that they may not read what is stored under it
	// either. The URL naming one of those still holds while its pin does: a
	// change from one concealed member to another is state RFC 3744 §3.1 keeps
	// from the requester, which the write must not reveal by failing. A name
	// without a pin fails as for an unset Concealed.
	Concealed map[string]*VisibilityPin
}

// ResourceStatePin is the state of a resource an If header list held through
// besides its locks (RFC 4918 §10.4.4): a member's entity tag, or a
// collection's sync token (RFC 6578 §5), pinned as the updated_at it is
// spelled from. Which one applies follows from the canonical path pinned; the
// zero value of either pins nothing.
//
// NotETags are the entity tags the list ruled out with Not, which the member
// must still not carry: a stored entity tag is a digest of the stored octets,
// so writing earlier octets again restores an earlier tag. A sync token ruled
// out needs no pin, as a collection's updated_at only moves forward.
//
// AddressBooks pins instead the state a generated resource is derived from,
// the birthday calendar or one of its members, which has none of its own.
type ResourceStatePin struct {
	ETag         string
	UpdatedAt    time.Time
	NotETags     []string
	AddressBooks *AddressBooksState
}

// AddressBooksState is the state of every address book of a user, and the
// UTC year, both of which the birthday calendar is generated from: a book's
// ctag counts each insert, update and delete of its contacts, so the state
// stays only while none of them changes, no book is added or removed, and the
// year has not turned.
type AddressBooksState struct {
	UserID int64
	Year   int
	Books  []AddressBookVersion
}

// AddressBookVersion is one address book's state within AddressBooksState.
type AddressBookVersion struct {
	ID        int64
	CTag      int64
	UpdatedAt time.Time
}

// ACLEntry represents a single access control entry (RFC 3744).
type ACLEntry struct {
	ID            int64
	ResourcePath  string
	PrincipalHref string
	IsGrant       bool
	Privilege     string
	Position      int
	CreatedAt     time.Time
}

// DeadProperty is a persistent, non-live WebDAV property bound to a canonical
// DAV resource path.
type DeadProperty struct {
	ResourcePath string
	NamespaceURI string
	LocalName    string
	InnerXML     string
	// Lang is the xml:lang in force for the value (RFC 4918 section 4.3),
	// empty when it has none.
	Lang      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// QName names a dead property by its XML namespace and local name.
type QName struct {
	NamespaceURI string
	LocalName    string
}

// DeadPropertyMutation sets or removes one dead property. Remove takes
// precedence over InnerXML; an empty InnerXML is a valid empty property value.
// Lang is the xml:lang stored with the value, empty for none.
type DeadPropertyMutation struct {
	NamespaceURI string
	LocalName    string
	InnerXML     string
	Lang         string
	Remove       bool
}

// PaginatedResult wraps a paginated query result.
type PaginatedResult[T any] struct {
	Items      []T
	TotalCount int
	Limit      int
	Offset     int
}
