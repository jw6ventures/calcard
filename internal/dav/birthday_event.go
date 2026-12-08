package dav

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) generateBirthdayEvents(ctx context.Context, userID int64) ([]store.Event, error) {
	contacts, err := h.listBoundedBirthdayContacts(ctx, userID)
	if err != nil {
		return nil, err
	}
	currentYear := birthdayGenerationYear()
	var events []store.Event
	for _, c := range contacts {
		if event, ok := birthdayEventFor(c, currentYear); ok {
			events = append(events, event)
		}
	}
	return events, nil
}

// birthdayEvent is the generated birthday event whose UID is uid, or nil.
func (h *DavServer) birthdayEvent(ctx context.Context, user *store.User, uid string) (*store.Event, error) {
	if user == nil {
		return nil, nil
	}
	events, err := h.generateBirthdayEvents(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	for i := range events {
		if events[i].UID == uid {
			return &events[i], nil
		}
	}
	return nil, nil
}

// birthdayEventFor generates the birthday event of contact c in currentYear,
// or reports false for a contact holding no birthday. It reads the contact's
// identity, display name, birthday and stamp, never its stored card.
func birthdayEventFor(c store.Contact, currentYear int) (store.Event, bool) {
	if c.Birthday == nil {
		return store.Event{}, false
	}

	displayName := "Unknown"
	if c.DisplayName != nil {
		displayName = *c.DisplayName
	}

	// X-CALCARD-CONTACT-UID carries the stored UID in the spelling a TEXT
	// value can hold; the event UID, which is also the resource name, spells
	// it so its href is one path segment (birthdayEventUID).
	contactUID := icalSafeUID(c.UID)
	uid := birthdayEventUID(c.AddressBookID, c.UID)

	// No age in the summary: the event recurs yearly, so a baked-in
	// "(turning N)" would be wrong every year after the first.
	summary := fmt.Sprintf("🎂 %s's Birthday", displayName)

	dtstart, rrule := birthdayRecurrence(*c.Birthday, currentYear)
	dtstartStr := dtstart.Format("20060102")

	var sb strings.Builder
	writeFoldedContentLine(&sb, "BEGIN:VCALENDAR")
	writeFoldedContentLine(&sb, "VERSION:2.0")
	writeFoldedContentLine(&sb, "PRODID:-//CalCard//Birthdays//EN")
	writeFoldedContentLine(&sb, "BEGIN:VEVENT")
	writeFoldedContentLine(&sb, "UID:"+uid)
	// DTSTAMP derives from the contact so the generated iCal (and its
	// ETag) stays stable across requests; time.Now() here would force
	// clients to re-download every birthday on every sync.
	dtstamp := c.LastModified.UTC()
	if c.LastModified.IsZero() {
		dtstamp = time.Unix(0, 0).UTC()
	}
	writeFoldedContentLine(&sb, "DTSTAMP:"+dtstamp.Format("20060102T150405Z"))
	writeFoldedContentLine(&sb, "DTSTART;VALUE=DATE:"+dtstartStr)
	writeFoldedContentLine(&sb, "SUMMARY:"+escapeICalText(summary))
	writeFoldedContentLine(&sb, "RRULE:"+rrule)
	writeFoldedContentLine(&sb, "TRANSP:TRANSPARENT") // Free/busy: free time
	writeFoldedContentLine(&sb, "CLASS:PUBLIC")

	// RFC 5545 §3.8.8.2: a non-standard property the server defines for its
	// own use carries a vendor id, so it cannot collide with another
	// implementation's property of the same purpose.
	writeFoldedContentLine(&sb, "X-CALCARD-TYPE:BIRTHDAY")
	writeFoldedContentLine(&sb, "X-CALCARD-CONTACT-UID:"+contactUID)

	writeFoldedContentLine(&sb, "END:VEVENT")
	writeFoldedContentLine(&sb, "END:VCALENDAR")

	rawICAL := sb.String()
	etag := fmt.Sprintf("%x", sha256.Sum256([]byte(rawICAL)))

	return store.Event{
		ID:           0, // Virtual event, no DB ID
		CalendarID:   birthdayCalendarID,
		UID:          uid,
		RawICAL:      rawICAL,
		ETag:         etag,
		Summary:      &summary,
		DTStart:      &dtstart,
		DTEnd:        nil,
		AllDay:       true,
		LastModified: c.LastModified,
	}, true
}

// escapeICalText escapes a string for use as an RFC 5545 §3.3.11 TEXT value. A
// line break becomes the literal \n escape sequence, and every other control
// character but tab is dropped: a raw CR or LF would end the content line the value is
// written into, leaving the remainder to be read as properties -- or whole
// components -- of its own.
func escapeICalText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\', ';', ',':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\r':
			b.WriteString("\\n")
			if i+1 < len(s) && s[i+1] == '\n' {
				i++
			}
		case '\n':
			b.WriteString("\\n")
		default:
			if isICalControlOctet(c) {
				continue
			}
			b.WriteByte(c)
		}
	}
	return b.String()
}

// birthdayEventUID names a contact's birthday resource. A contact is identified
// by its UID within one address book, so the book is part of the name.
//
// The name is also the resource's one path segment, so a '/' the stored UID
// carries is percent-encoded beside the octets icalSafeUID encodes: a name
// holding a slash -- or a dot segment between two, as in team/../alice --
// has no href that reaches it, and the resource would be listed but never
// fetched. icalSafeUID has already encoded every '%', so each stored UID
// keeps exactly one spelling, and the href percent-encodes the name once
// more (calendarObjectHref), which a request path decodes back to it.
func birthdayEventUID(addressBookID int64, contactUID string) string {
	return fmt.Sprintf("birthday-%d-%s@calcard", addressBookID, strings.ReplaceAll(icalSafeUID(contactUID), "/", "%2F"))
}

// birthdayNoYearStartYear anchors the DTSTART of a year-less birthday. It is a
// leap year so February 29 is a valid start.
const birthdayNoYearStartYear = 1972

// birthdayGenerationYear is the year birth years are judged against.
func birthdayGenerationYear() int {
	return time.Now().UTC().Year()
}

// birthYearKnown reports whether a stored year is a real birth year. The store
// keeps a year-less birthday in store.NoYearBirthdayYear, and clients that
// cannot write one use an early stand-in year of their own (Apple writes
// 1604), so only years from 1900 to the current one count.
func birthYearKnown(year, currentYear int) bool {
	return year >= 1900 && year <= currentYear
}

// birthdayRecurrence returns a birthday's DTSTART and RRULE. DTSTART is the
// birth date, or birthdayNoYearStartYear when the year is not a birth year, so
// the body depends only on the contact and the year it is generated in. A
// February 29 birthday recurs on the last day of February, so it falls on
// February 28 in common years.
func birthdayRecurrence(birthday time.Time, currentYear int) (time.Time, string) {
	year := birthday.Year()
	if !birthYearKnown(year, currentYear) {
		year = birthdayNoYearStartYear
	}
	start := time.Date(year, birthday.Month(), birthday.Day(), 0, 0, 0, 0, time.UTC)
	if birthday.Month() == time.February && birthday.Day() == 29 {
		return start, "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=-1"
	}
	return start, "FREQ=YEARLY"
}

// icalSafeUID percent-encodes the octets of a stored UID that a TEXT value
// cannot carry unescaped: control octets, the TEXT delimiters , ; \ and the %
// introducer itself, so distinct UIDs keep distinct spellings. Other UIDs are
// returned unchanged, so their hrefs stay stable.
func icalSafeUID(uid string) string {
	escapeFrom := -1
	for i := 0; i < len(uid); i++ {
		if needsICalUIDEscape(uid[i]) {
			escapeFrom = i
			break
		}
	}
	if escapeFrom < 0 {
		return uid
	}
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(uid) + 2)
	b.WriteString(uid[:escapeFrom])
	for i := escapeFrom; i < len(uid); i++ {
		c := uid[i]
		if !needsICalUIDEscape(c) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0F])
	}
	return b.String()
}

func needsICalUIDEscape(c byte) bool {
	switch c {
	case '%', ',', ';', '\\':
		return true
	}
	return isICalControlOctet(c)
}

// isICalControlOctet reports whether an octet may not appear in a content line.
// RFC 5545 §3.1 admits tab and the printable characters; every other C0 octet,
// and DEL, is excluded. The test is safe to apply octet by octet because no
// octet of a multi-octet UTF-8 sequence falls below 0x80.
func isICalControlOctet(c byte) bool {
	return (c < 0x20 && c != '\t') || c == 0x7F
}
