package vcard

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/ical"
)

// The vCard versions: 2.1 is read only to convert it, 3.0 (RFC 2426) and 4.0
// (RFC 6350) are stored and served.
const (
	Version21 = "2.1"
	Version30 = "3.0"
	Version40 = "4.0"
)

// SupportedVersion reports whether v is a version a card may be stored as.
func SupportedVersion(v string) bool {
	return v == Version30 || v == Version40
}

// MaxUIDOctets bounds a UID: it is the key of a unique index, whose entries
// PostgreSQL limits in size. It matches store.MaxIdentifierOctets.
const MaxUIDOctets = 1024

var (
	// ErrMalformed is matched by every refusal of a card's structure: its
	// envelope, its VERSION, or content that cannot be read.
	ErrMalformed = errors.New("malformed vCard")
	// ErrMissingFN reports a card with no name to show.
	ErrMissingFN = errors.New("VCARD must contain FN")
	// ErrNonContentLine reports a submitted card holding a line that is not an
	// RFC 6350 Section 3.3 content line. It matches ErrMalformed.
	ErrNonContentLine = malformed("VCARD contains a line that is not a content line")
)

// kindError keeps a refusal's own text while matching a sentinel.
type kindError struct {
	message string
	kind    error
}

func (e *kindError) Error() string { return e.message }
func (e *kindError) Unwrap() error { return e.kind }

func malformed(message string) error { return &kindError{message: message, kind: ErrMalformed} }

// ValidateEnvelope checks that the data is exactly one whole VCARD: the first
// content line opens it, the last closes it, and no delimiter line sits between.
// Delimiters are matched as whole content lines, so a value that merely spells
// one out is not mistaken for one.
func ValidateEnvelope(data string) error {
	return validateEnvelope(ContentLines(data))
}

func validateEnvelope(lines []string) error {
	if len(lines) == 0 || !isDelimiter(lines[0], "BEGIN") {
		return malformed("missing BEGIN:VCARD")
	}
	if !isDelimiter(lines[len(lines)-1], "END") {
		return malformed("missing END:VCARD")
	}
	var begins, ends int
	for _, line := range lines {
		switch {
		case isDelimiter(line, "BEGIN"):
			begins++
		case isDelimiter(line, "END"):
			ends++
		}
	}
	if begins != ends {
		return malformed("unbalanced VCARD tags")
	}
	if begins != 1 {
		return malformed("address object resources must contain exactly one VCARD")
	}
	return nil
}

func isDelimiter(line, keyword string) bool {
	return strings.EqualFold(strings.TrimSpace(line), keyword+":VCARD")
}

// Structure is the property presence callers judge a card by. Readers apply
// different policies to it, so the reading is shared and the rules are not.
type Structure struct {
	Versions []string
	// UID is the value of the first UID property.
	UID      string
	UIDCount int
	// LongestUID is the length in octets of the longest UID value.
	LongestUID int
	EmptyUID   bool
	// HasFN and HasN report that the property is present, whatever its value:
	// RFC 6350 Section 6.2.1 requires FN and an empty text value is grammatical.
	HasFN bool
	HasN  bool
	// nonContentLines are the lines that are not RFC 6350 Section 3.3 content
	// lines.
	nonContentLines []nonContentLine
}

// nonContentLine is an unfolded line without its surrounding white space, and
// its number, counted from 1 over the card's unfolded, non-blank lines.
type nonContentLine struct {
	number int
	text   string
}

// ReadStructure reads the Structure of a card whose envelope is valid.
func ReadStructure(data string) Structure {
	return readStructure(ContentLines(data))
}

func readStructure(lines []string) Structure {
	var s Structure
	for i, raw := range lines {
		raw = strings.TrimSpace(raw)
		line, ok := ParseLine(raw)
		if !ok || !isContentLineName(raw) {
			s.nonContentLines = append(s.nonContentLines, nonContentLine{number: i + 1, text: raw})
		}
		if !ok {
			continue
		}
		value := strings.TrimSpace(line.Value)
		switch strings.ToUpper(line.Name) {
		case "VERSION":
			s.Versions = append(s.Versions, value)
		case "FN":
			s.HasFN = true
		case "N":
			s.HasN = true
		case "UID":
			if s.UIDCount == 0 {
				s.UID = value
			}
			s.UIDCount++
			s.LongestUID = max(s.LongestUID, len(value))
			s.EmptyUID = s.EmptyUID || value == ""
		}
	}
	return s
}

// maxDescribedNameOctets bounds the property name a nonContentLine is
// described by.
const maxDescribedNameOctets = 64

// String identifies the line by its number and, when the text in front of its
// parameters could be a property name, by that text. The description is
// logged, and the line may be a fragment of a value, such as a quoted-printable
// continuation, so text that reads as an address, a number or prose is left
// out. A fragment shaped like a name cannot be told from one.
func (l nonContentLine) String() string {
	description := fmt.Sprintf("unfolded line %d", l.number)
	colon := strings.IndexByte(l.text, ':')
	if colon <= 0 {
		return description
	}
	name, _, _ := strings.Cut(l.text[:colon], ";")
	if len(name) > maxDescribedNameOctets || !resemblesPropertyName(strings.TrimSpace(name)) {
		return description
	}
	return fmt.Sprintf("%s, property name %q", description, name)
}

// resemblesPropertyName reports whether s starts with a letter and holds only
// the characters of a grouped property name and "/", which legacy names use.
func resemblesPropertyName(s string) bool {
	if s == "" || !(s[0] >= 'a' && s[0] <= 'z' || s[0] >= 'A' && s[0] <= 'Z') {
		return false
	}
	for _, part := range strings.FieldsFunc(s, func(r rune) bool { return r == '.' || r == '/' }) {
		if !isToken(part) {
			return false
		}
	}
	return true
}

// isContentLineName reports whether the group and name in front of a line's
// parameters are made of letters, digits, hyphens and underscores, with the
// group, when there is one, separated by a period. RFC 6350 Section 3.3 has no
// underscore; it is accepted because clients write it, and refusing it would
// stop a contact that carries such a line from syncing.
func isContentLineName(raw string) bool {
	colon := ical.IndexOutsideQuotes(raw, ':')
	if colon <= 0 {
		return false
	}
	name, _, _ := strings.Cut(raw[:colon], ";")
	if strings.ContainsAny(name, `"`) {
		return false
	}
	if group, property, grouped := strings.Cut(name, "."); grouped {
		return isToken(group) && isToken(property)
	}
	return isToken(name)
}

func isToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// ValidateSubmitted applies Validate and also refuses a card holding a line
// that is not a content line. Validate tolerates such lines because a card
// already stored may hold them, and it must still be readable, editable and
// exportable; a card a client submits now is held to the grammar.
func ValidateSubmitted(data string, requireUID bool) error {
	_, err := InspectSubmitted(data, requireUID)
	return err
}

// InspectSubmitted validates a card as ValidateSubmitted does and returns its
// Structure.
func InspectSubmitted(data string, requireUID bool) (Structure, error) {
	s, err := Inspect(data, requireUID)
	if err != nil {
		return Structure{}, err
	}
	if len(s.nonContentLines) > 0 {
		return Structure{}, nonContentLineError(s.nonContentLines[0])
	}
	return s, nil
}

func nonContentLineError(line nonContentLine) error {
	return fmt.Errorf("%w: %s", ErrNonContentLine, line)
}

// StoredLine is an unfolded line of a stored card.
type StoredLine struct {
	Text string
	// Served is the line as the card's conversion to the submitted card's
	// version writes it: Text when the versions are the same.
	Served string
}

// ValidateReplacement applies ValidateSubmitted to a card submitted in place
// of the one holding the stored lines, except that a line that is not a
// content line is accepted when it is a stored line in either form: a client
// writes back the lines of a card it did not change, and refusing them would
// strand a contact stored before the grammar was enforced. Each stored line
// admits one submitted line, whichever form it takes.
func ValidateReplacement(data string, stored []StoredLine, requireUID bool) error {
	s, err := Inspect(data, requireUID)
	if err != nil {
		return err
	}
	servedAs := make(map[string]string, len(stored))
	unclaimed := make(map[string]int, len(stored))
	for _, line := range stored {
		served := strings.TrimSpace(line.Served)
		servedAs[strings.TrimSpace(line.Text)] = served
		unclaimed[served]++
	}
	for _, line := range s.nonContentLines {
		served := line.text
		if unclaimed[served] == 0 {
			served = servedAs[line.text]
		}
		if unclaimed[served] == 0 {
			return nonContentLineError(line)
		}
		unclaimed[served]--
	}
	return nil
}

// Validate applies the rules every stored card is held to: one whole VCARD
// declaring exactly one supported VERSION, at most one non-empty UID (exactly
// one when requireUID), and an FN.
func Validate(data string, requireUID bool) error {
	_, err := Inspect(data, requireUID)
	return err
}

// Inspect validates a card as Validate does, unfolding it once, and returns
// its Structure.
func Inspect(data string, requireUID bool) (Structure, error) {
	lines := ContentLines(data)
	if err := validateEnvelope(lines); err != nil {
		return Structure{}, err
	}
	s := readStructure(lines)
	return s, s.check(requireUID)
}

func (s Structure) check(requireUID bool) error {
	for _, version := range s.Versions {
		if !SupportedVersion(version) {
			return malformed("unsupported VCARD version")
		}
	}
	if s.EmptyUID {
		return errors.New("VCARD UID must not be empty")
	}
	if len(s.Versions) != 1 {
		return malformed("VCARD must contain exactly one VERSION")
	}
	if s.UIDCount > 1 || (requireUID && s.UIDCount != 1) {
		return errors.New("VCARD must contain exactly one UID")
	}
	if s.LongestUID > MaxUIDOctets {
		return fmt.Errorf("VCARD UID must be at most %d octets", MaxUIDOctets)
	}
	if !s.HasFN {
		return ErrMissingFN
	}
	return nil
}

// CheckOctets refuses data a card cannot be stored as: octets that are not
// UTF-8, and control characters other than the line breaks between content
// lines and tab.
func CheckOctets(data string) error {
	if !utf8.ValidString(data) {
		return malformed("vCard data is not valid UTF-8")
	}
	for i := 0; i < len(data); i++ {
		if c := data[i]; c != '\r' && c != '\n' && ical.IsControlOctet(c) {
			return malformed("vCard data contains control characters")
		}
	}
	return nil
}

// UID returns the value of the card's first UID property, parameters and group
// allowed, or "" when it has none.
func UID(data string) string {
	for _, raw := range ContentLines(data) {
		line, ok := ParseLine(strings.TrimSpace(raw))
		if ok && line.Is("UID") {
			return strings.TrimSpace(line.Value)
		}
	}
	return ""
}
