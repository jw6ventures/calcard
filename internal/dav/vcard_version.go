package dav

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/vcard"
)

// Address data is stored exactly as the writing client sent it, but CardDAV
// clients pick a vCard version from CARDDAV:supported-address-data and then ask
// for that version on every read (RFC 6352 Section 10.4). Because CalCard
// advertises both 3.0 and 4.0, it has to be able to hand either one back: a
// refusal makes the resource invisible to the client, and the sync token still
// moves, so the client never asks again.

// Properties RFC 6350 removed from vCard 3.0. Nothing in vCard 4.0 names them,
// so an upgrade carries them across under vcardPreservedPropertyPrefix instead
// of emitting a property a 4.0 parser must reject.
var vcard3OnlyProperties = map[string]struct{}{
	"AGENT":       {},
	"CLASS":       {},
	"LABEL":       {},
	"MAILER":      {},
	"NAME":        {},
	"PROFILE":     {},
	"SORT-STRING": {},
}

// Properties RFC 6350 and the registrations after it (RFC 6474, RFC 6715, RFC
// 8605) introduced that RFC 2426 has no equivalent for, not even a conventional
// X- name, so a downgrade carries them the same way.
var vcard4OnlyProperties = map[string]struct{}{
	"BIRTHPLACE":    {},
	"CLIENTPIDMAP":  {},
	"CONTACT-URI":   {},
	"DEATHDATE":     {},
	"DEATHPLACE":    {},
	"EXPERTISE":     {},
	"HOBBY":         {},
	"INTEREST":      {},
	"LANG":          {},
	"ORG-DIRECTORY": {},
	"RELATED":       {},
	"XML":           {},
}

// Of the carried properties, the ones whose value is a date, which is mapped
// between the two ISO 8601 forms on the way.
var vcardCarriedDateProperties = map[string]struct{}{
	"DEATHDATE": {},
}

// vCard 3.0 allows one N and one FN, while vCard 4.0 allows alternatives of
// them that share an ALTID (RFC 6350 Section 5.4) and any number of FN. The
// first stays the 3.0 property and the others are carried. An N is restored
// only as an alternative, since RFC 6350 Section 6.2.2 allows no other second N.
var vcardAlternativeProperties = map[string]struct{}{
	"FN": {},
	"N":  {},
}

// Parameters RFC 6350 added. RFC 2426 parsers have no meaning for them, but the
// card a 3.0 client PUTs back replaces the stored one, so they ride across
// under vcardPreservedPropertyPrefix like the properties do.
var vcard4OnlyParameters = []string{"ALTID", "PID", "SORT-AS", "MEDIATYPE"}

// vcardPreservedPropertyPrefix carries a property the target version has no
// name for. Clients read a card in their preferred version, edit one field and
// PUT the whole card back, which replaces the stored copy -- so a property
// dropped on the way out is deleted from the server on the next ordinary edit.
// Riding across under an x-name, legal in both RFC 2426 Section 4 and RFC 6350
// Section 6.10, keeps the value intact for the reverse conversion to restore.
const vcardPreservedPropertyPrefix = "X-CALCARD-"

// restoreVCardProperty undoes the carry when a card is converted back to the
// version that named the property. The prefix is sliced off the verbatim name
// rather than the upper-cased one so the client's original spelling survives.
func restoreVCardProperty(line *vcardLine, upperName string, named map[string]struct{}) bool {
	if !strings.HasPrefix(upperName, vcardPreservedPropertyPrefix) {
		return false
	}
	if _, ok := named[upperName[len(vcardPreservedPropertyPrefix):]]; !ok {
		return false
	}
	line.name = line.name[len(vcardPreservedPropertyPrefix):]
	return true
}

// Group membership predates vCard 4.0 KIND/MEMBER; 3.0 clients (and DAVx5's
// vCard 3 group strategy) use the Apple address book server names instead.
// X-GENDER has no upgrade counterpart on purpose: its values are free text,
// while RFC 6350 GENDER takes a single sex code.
var vcardPropertyDowngrades = map[string]string{
	"KIND":        "X-ADDRESSBOOKSERVER-KIND",
	"MEMBER":      "X-ADDRESSBOOKSERVER-MEMBER",
	"ANNIVERSARY": "X-ANNIVERSARY",
	"GENDER":      "X-GENDER",
}

var vcardPropertyUpgrades = map[string]string{
	"X-ADDRESSBOOKSERVER-KIND":   "KIND",
	"X-ADDRESSBOOKSERVER-MEMBER": "MEMBER",
	"X-ANNIVERSARY":              "ANNIVERSARY",
}

// vCard 3.0 names a binary property's format with a TYPE parameter; vCard 4.0
// carries the same payload in a data: URI, so the two have to be mapped onto
// each other in both directions.
var vcardBinaryMediaTypes = map[string]string{
	"JPEG":  "image/jpeg",
	"JPG":   "image/jpeg",
	"PNG":   "image/png",
	"GIF":   "image/gif",
	"BMP":   "image/bmp",
	"TIFF":  "image/tiff",
	"WEBP":  "image/webp",
	"SVG":   "image/svg+xml",
	"MP3":   "audio/mpeg",
	"MPEG":  "audio/mpeg",
	"WAVE":  "audio/wav",
	"WAV":   "audio/wav",
	"AIFF":  "audio/aiff",
	"OGG":   "audio/ogg",
	"PGP":   "application/pgp-keys",
	"X509":  "application/x-x509-ca-cert",
	"PKCS7": "application/pkcs7-mime",
}

// The canonical vCard 3.0 TYPE value for a media type, kept separate from the
// table above because that one carries aliases and inverting it would not be
// deterministic.
var vcardBinaryTypeParams = map[string]string{
	"image/jpeg":                 "JPEG",
	"image/png":                  "PNG",
	"image/gif":                  "GIF",
	"image/bmp":                  "BMP",
	"image/tiff":                 "TIFF",
	"image/webp":                 "WEBP",
	"image/svg+xml":              "SVG",
	"audio/mpeg":                 "MP3",
	"audio/wav":                  "WAVE",
	"audio/aiff":                 "AIFF",
	"audio/ogg":                  "OGG",
	"application/pgp-keys":       "PGP",
	"application/x-x509-ca-cert": "X509",
	"application/pkcs7-mime":     "PKCS7",
}

var vcardBinaryProperties = map[string]struct{}{
	"PHOTO": {},
	"LOGO":  {},
	"SOUND": {},
	"KEY":   {},
}

// Properties whose value is a date or timestamp, which vCard 3.0 writes in ISO
// 8601 extended form and vCard 4.0 in basic form.
var vcardDateProperties = map[string]struct{}{
	"ANNIVERSARY":   {},
	"BDAY":          {},
	"REV":           {},
	"X-ANNIVERSARY": {},
}

var (
	extendedDateRe     = regexp.MustCompile(`^(\d{4})-(\d{2})-(\d{2})$`)
	extendedMonthDayRe = regexp.MustCompile(`^--(\d{2})-(\d{2})$`)
	basicDateRe        = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})$`)
	basicMonthDayRe    = regexp.MustCompile(`^--(\d{2})(\d{2})$`)
	// vCard 4.0 times have no fractions of a second (RFC 6350 Section 4.3.3),
	// so the extended form's fraction is not carried across.
	extendedTimeRe = regexp.MustCompile(`^(\d{2})(?::(\d{2})(?::(\d{2})(?:[.,]\d+)?)?)?(Z|[+-]\d{2}(?::?\d{2})?)?$`)
	basicTimeRe    = regexp.MustCompile(`^(\d{2})(?:(\d{2})(\d{2})?)?(Z|[+-]\d{2}(?:\d{2})?)?$`)
	extendedOffset = regexp.MustCompile(`^([+-])(\d{2}):?(\d{2})?$`)
	basicOffset    = regexp.MustCompile(`^([+-])(\d{2})(\d{2})?$`)
)

// vcardLine is one unfolded content line: an optional group prefix, the
// property name as it was written, its parameters in the order they were
// written, and the raw (still escaped) value. Property names are compared
// case-insensitively but kept verbatim, so conversion never rewrites the
// spelling of a name it does not map, which a client may recognise by sight
// (Apple's X-ABLabel, say).
type vcardLine struct {
	group  string
	name   string
	params []vcardLineParam
	value  string
}

type vcardLineParam struct {
	name   string
	values []string
}

// errVCardConversionRefused reports a card that cannot be mapped onto the
// requested version, which is the CARDDAV:supported-address-data-conversion
// precondition.
var errVCardConversionRefused = errors.New("vCard cannot be converted to the requested version")

// vcardConversionCheckInterval is how many content lines are converted between
// looks at the request context.
const vcardConversionCheckInterval = 256

// convertVCardVersion rewrites raw into the requested vCard version. It reports
// false when the stored data cannot be mapped onto that version at all, which
// is the CARDDAV:supported-address-data-conversion precondition.
func convertVCardVersion(raw, target string) (string, bool) {
	converted, err := convertVCardVersionContext(context.Background(), raw, target)
	return converted, err == nil
}

// convertVCardVersionContext is convertVCardVersion for a caller with a
// request to answer: it stops with the context's error once the request is
// cancelled, and reports errVCardConversionRefused for the precondition.
func convertVCardVersionContext(ctx context.Context, raw, target string) (string, error) {
	source, err := storedVCardVersion(raw)
	if err != nil {
		return "", errVCardConversionRefused
	}
	return convertVCardVersionFrom(ctx, raw, source, target)
}

// vcardConversionPossible reports whether a card whose VERSION is source has
// any conversion to target at all. Only 3.0 and 4.0 map onto each other, so
// every other pair is refused without reading the card.
func vcardConversionPossible(source, target string) bool {
	return (source == "3.0" && target == "4.0") || (source == "4.0" && target == "3.0")
}

// convertVCardVersionFrom is convertVCardVersionContext for a caller that has
// already read raw's VERSION as source, so the card is not parsed again just
// to learn it.
func convertVCardVersionFrom(ctx context.Context, raw, source, target string) (string, error) {
	target = strings.TrimSpace(target)
	if source == target {
		return raw, nil
	}

	var convert func(vcardLine) (vcardLine, bool)
	switch {
	case source == "3.0" && target == "4.0":
		convert = upgradeVCardLine
	case source == "4.0" && target == "3.0":
		convert = newVCardDowngrader()
	default:
		return "", errVCardConversionRefused
	}

	card, err := convertContentLines(ctx, raw, convert)
	if err != nil {
		return "", err
	}
	out := card.lines

	// Rewriting content lines one at a time cannot produce a property the
	// source version never had, and the two versions do not require the same
	// ones. Deriving the missing one is what keeps the conversion a conversion:
	// refusing instead would hide the resource from the client for good, since
	// the sync token advances either way and the card is never asked for again.
	if target == "3.0" && card.formatted.seen {
		out = card.structured.fill(out, "N", structuredNameFromFormatted(card.formatted.line.value))
	}
	if target == "4.0" && card.structured.seen {
		out = card.formatted.fill(out, "FN", formattedNameFromStructured(card.structured.line.value))
	}
	out = versionLineAfterBegin(out, target)

	var folded strings.Builder
	for _, line := range out {
		vcard.WriteLine(&folded, line)
	}
	converted := folded.String()
	if err := validateVCardForVersion(converted, target); err != nil {
		// Judged against the card that was stored, not against the target
		// version alone. A card already invalid in its own version is handed
		// back converted as far as it goes: refusing it would hide the resource
		// from the client for good, since the sync token advances either way
		// and the card is never asked for again. A *valid* card that will not
		// convert is the real CARDDAV:supported-address-data-conversion
		// precondition, and with the repairs above nothing should reach it --
		// which is what makes this worth checking rather than assuming.
		if validateVCardForVersion(raw, source) == nil {
			return "", errVCardConversionRefused
		}
	}
	return converted, nil
}

// convertedCard is the content lines of a card after conversion, with the FN
// and N the conversion wrote.
type convertedCard struct {
	lines                 []string
	formatted, structured derivedName
}

// convertContentLines converts every content line of raw, checking the
// context as it goes.
func convertContentLines(ctx context.Context, raw string, convert func(vcardLine) (vcardLine, bool)) (convertedCard, error) {
	lines := ical.UnfoldLines(raw)
	card := convertedCard{lines: make([]string, 0, len(lines))}
	for i, line := range lines {
		if i%vcardConversionCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return convertedCard{}, err
			}
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parsed, ok := parseVCardLine(line)
		if !ok {
			// Malformed content lines are passed through untouched rather than
			// dropped: the stored copy is the authority over its own content.
			card.lines = append(card.lines, line)
			continue
		}
		converted, keep := convert(parsed)
		if !keep {
			continue
		}
		switch strings.ToUpper(converted.name) {
		case "FN":
			card.formatted.note(converted, len(card.lines))
		case "N":
			card.structured.note(converted, len(card.lines))
		}
		card.lines = append(card.lines, converted.String())
	}
	if len(card.lines) == 0 {
		return convertedCard{}, errVCardConversionRefused
	}
	return card, nil
}

// storedVCardVersion reads the VERSION of a stored card, wherever it sits in
// the card and whatever group or parameters it was written with.
func storedVCardVersion(raw string) (string, error) {
	versions := vcard.ReadStructure(raw).Versions
	switch len(versions) {
	case 0:
		return "", fmt.Errorf("no VERSION property found in vCard data")
	case 1:
		if versions[0] == "" {
			return "", fmt.Errorf("empty VERSION property")
		}
		return versions[0], nil
	default:
		return "", fmt.Errorf("multiple VERSION properties found in vCard data")
	}
}

// derivedName follows the first FN or N a conversion wrote, so the one the
// target version requires can be derived from the other.
type derivedName struct {
	seen  bool
	line  vcardLine
	index int
}

func (d *derivedName) note(line vcardLine, index int) {
	if !d.seen {
		*d = derivedName{seen: true, line: line, index: index}
	}
}

// fill writes the derived value into the property the card has, when that one
// is empty, or adds the property when the card has none.
func (d *derivedName) fill(out []string, name, derived string) []string {
	switch {
	case !d.seen:
		return insertBeforeVCardEnd(out, name+":"+derived)
	case strings.TrimSpace(d.line.value) == "" && derived != "":
		d.line.value = derived
		out[d.index] = d.line.String()
	}
	return out
}

// versionLineAfterBegin moves the VERSION line to follow BEGIN, which RFC 6350
// Sections 3.3 and 6.7.9 require and a stored card may not do.
func versionLineAfterBegin(lines []string, version string) []string {
	if len(lines) < 2 || !strings.EqualFold(lines[0], "BEGIN:VCARD") {
		return lines
	}
	declaration := "VERSION:" + version
	at := slices.IndexFunc(lines, func(line string) bool { return strings.EqualFold(line, declaration) })
	if at <= 1 {
		return lines
	}
	moved := lines[at]
	lines = slices.Delete(lines, at, at+1)
	return slices.Insert(lines, 1, moved)
}

// insertBeforeVCardEnd puts a derived content line where a property belongs,
// which is inside the card rather than after it.
func insertBeforeVCardEnd(lines []string, line string) []string {
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.EqualFold(strings.TrimSpace(lines[i]), "END:VCARD") {
			return append(lines[:i:i], append([]string{line}, lines[i:]...)...)
		}
	}
	return append(lines, line)
}

// structuredNameFromFormatted derives the N value RFC 2426 Section 3.1.2
// requires from the FN a vCard 4.0 card is guaranteed to carry.
//
// The last whitespace-separated word becomes the family name and the rest the
// given name, which is the reading that makes a converted card sort and display
// the way a 3.0 client expects. It is a guess about a name -- no split can be
// derived from FN with certainty -- so it is only ever made when the card has no
// N of its own, and never overwrites one.
//
// FN is one text value, so a semicolon or comma in it is part of a name and is
// escaped here rather than read as a component or list separator of N.
func structuredNameFromFormatted(formatted string) string {
	words := strings.Fields(escapeTextDelimiters(formatted))
	switch len(words) {
	case 0:
		return ";;;;"
	case 1:
		return words[0] + ";;;;"
	default:
		return words[len(words)-1] + ";" + strings.Join(words[:len(words)-1], " ") + ";;;"
	}
}

// escapeTextDelimiters escapes the semicolons and commas of a text value that
// are not already escaped.
func escapeTextDelimiters(value string) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		switch c := value[i]; c {
		case '\\':
			b.WriteByte(c)
			if i+1 < len(value) {
				i++
				b.WriteByte(value[i])
			}
		case ';', ',':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// formattedNameFromStructured derives the FN RFC 6350 Section 6.2.1 makes
// mandatory from the N components, read in the order a name is spoken rather
// than the order the property stores them. A component holding a list of names
// (RFC 6350 Section 6.2.2) is spoken as the names one after another.
func formattedNameFromStructured(structured string) string {
	components := splitVCardComponents(structured)
	component := func(i int) string {
		if i < len(components) {
			return spokenNames(components[i])
		}
		return ""
	}
	// prefix, given, additional, family, suffix
	ordered := []string{component(3), component(1), component(2), component(0), component(4)}
	spoken := make([]string, 0, len(ordered))
	for _, part := range ordered {
		if part != "" {
			spoken = append(spoken, part)
		}
	}
	return strings.Join(spoken, " ")
}

// spokenNames joins the elements of an N component's comma-separated list.
func spokenNames(component string) string {
	var names []string
	start := 0
	for i := 0; i <= len(component); i++ {
		switch {
		case i < len(component) && component[i] == '\\':
			i++
		case i == len(component) || component[i] == ',':
			if name := strings.TrimSpace(component[start:i]); name != "" {
				names = append(names, name)
			}
			start = i + 1
		}
	}
	return strings.Join(names, " ")
}

// splitVCardComponents splits a structured property value on its unescaped
// semicolons, leaving every escape sequence in the components untouched.
func splitVCardComponents(value string) []string {
	var components []string
	var current strings.Builder
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\\':
			current.WriteByte(value[i])
			if i+1 < len(value) {
				i++
				current.WriteByte(value[i])
			}
		case ';':
			components = append(components, current.String())
			current.Reset()
		default:
			current.WriteByte(value[i])
		}
	}
	return append(components, current.String())
}

// addressDataForVersion returns the data to hand a client that asked for a
// specific vCard version, converting the stored copy when they differ.
func addressDataForVersion(raw, version string) (string, bool) {
	version = strings.TrimSpace(version)
	if version == "" {
		return raw, true
	}
	return convertVCardVersion(raw, version)
}

func upgradeVCardLine(line vcardLine) (vcardLine, bool) {
	name := strings.ToUpper(line.name)
	switch name {
	case "BEGIN", "END":
		return line, true
	case "VERSION":
		return vcardLine{name: line.name, value: "4.0"}, true
	}
	// Carried and restored verbatim: the value means nothing to this version,
	// so any rewriting below would only corrupt what the other version reads.
	if _, removed := vcard3OnlyProperties[name]; removed {
		line.name = vcardPreservedPropertyPrefix + line.name
		return line, true
	}
	if name == vcardPreservedPropertyPrefix+"N" && len(line.paramValues("ALTID")) == 0 {
		return line, true
	}
	if restoreVCardProperty(&line, name, vcardAlternativeProperties) {
		return line, true
	}
	if restoreVCardProperty(&line, name, vcard4OnlyProperties) {
		if _, dated := vcardCarriedDateProperties[strings.ToUpper(line.name)]; dated && !line.hasParamValue("VALUE", "TEXT") {
			line.value = compactVCardDateTime(line.value)
		}
		return line, true
	}

	// vCard 4.0 is always UTF-8 and spells the URI value type "uri".
	line.removeParams("CHARSET")
	line.replaceParamValue("VALUE", "URL", "uri")
	line.replaceParamValue("VALUE", "BINARY", "uri")

	for _, param := range vcard4OnlyParameters {
		line.renameParam(vcardPreservedPropertyPrefix+param, param)
	}
	upgradePreferenceParam(&line)
	if name == "EMAIL" {
		line.removeParamValues("TYPE", "INTERNET", "X400")
	}
	upgradeBinaryValue(&line, name)
	upgradeTypedValue(&line, name)
	if renamed, ok := vcardPropertyUpgrades[name]; ok {
		line.name = renamed
	}
	return line, true
}

// newVCardDowngrader returns the line conversion for a 4.0 card. It keeps the
// N and FN it has already passed, since which one stays the property depends on
// the lines before it.
func newVCardDowngrader() func(vcardLine) (vcardLine, bool) {
	seen := map[string]struct{}{}
	return func(line vcardLine) (vcardLine, bool) {
		name := strings.ToUpper(line.name)
		if _, single := vcardAlternativeProperties[name]; single {
			if _, repeated := seen[name]; repeated {
				line.name = vcardPreservedPropertyPrefix + line.name
				return line, true
			}
			seen[name] = struct{}{}
		}
		return downgradeVCardLine(line)
	}
}

func downgradeVCardLine(line vcardLine) (vcardLine, bool) {
	name := strings.ToUpper(line.name)
	switch name {
	case "BEGIN", "END":
		return line, true
	case "VERSION":
		return vcardLine{name: line.name, value: "3.0"}, true
	}
	// Carried and restored verbatim, as on the upgrade path above.
	if _, added := vcard4OnlyProperties[name]; added {
		if _, dated := vcardCarriedDateProperties[name]; dated && !line.hasParamValue("VALUE", "TEXT") {
			line.value = expandVCardDateTime(line.value)
		}
		line.name = vcardPreservedPropertyPrefix + line.name
		return line, true
	}
	if restoreVCardProperty(&line, name, vcard3OnlyProperties) {
		return line, true
	}

	downgradePreferenceParam(&line)
	downgradeBinaryValue(&line, name)
	if name == "TEL" && strings.HasPrefix(strings.ToLower(line.value), "tel:") {
		line.value = line.value[len("tel:"):]
		line.removeParamValues("VALUE", "URI")
	}
	downgradeTypedValue(&line, name)
	for _, param := range vcard4OnlyParameters {
		line.renameParam(param, vcardPreservedPropertyPrefix+param)
	}
	if renamed, ok := vcardPropertyDowngrades[name]; ok {
		line.name = renamed
	}
	return line, true
}

// upgradeTypedValue rewrites the values whose syntax differs between the
// versions: time zones, dates and geographic positions.
func upgradeTypedValue(line *vcardLine, name string) {
	switch name {
	case "TZ":
		upgradeTimeZone(line)
	case "GEO":
		line.value = upgradeGeoValue(line.value)
	default:
		if _, dated := vcardDateProperties[name]; dated && !line.hasParamValue("VALUE", "TEXT") {
			upgradeDateValue(line, name)
		}
	}
}

func downgradeTypedValue(line *vcardLine, name string) {
	switch name {
	case "TZ":
		downgradeTimeZone(line)
	case "GEO":
		line.value = downgradeGeoValue(line.value)
	default:
		if _, dated := vcardDateProperties[name]; dated && !line.hasParamValue("VALUE", "TEXT") {
			line.value = expandVCardDateTime(line.value)
			standInYear(line)
		}
	}
}

// appleStandInYear is the year Apple writes in place of a missing one.
const appleStandInYear = "1604"

// standInYear gives a year-less date the form RFC 2426 can express, which has
// no truncated date: the stand-in year Apple's clients write, named in
// X-APPLE-OMIT-YEAR so that they and this server read it as no year.
func standInYear(line *vcardLine) {
	rest, ok := strings.CutPrefix(line.value, "--")
	if !ok || len(line.paramValues("X-APPLE-OMIT-YEAR")) > 0 {
		return
	}
	if len(rest) < 5 || rest[2] != '-' {
		return
	}
	line.value = appleStandInYear + "-" + rest
	line.setParamValues("X-APPLE-OMIT-YEAR", []string{appleStandInYear})
}

// upgradePreferenceParam turns the vCard 3.0 TYPE=PREF marker into the vCard
// 4.0 PREF parameter, restoring the rank a downgrade carried. A rank whose
// marker a 3.0 client has since cleared is stale and is dropped with it.
func upgradePreferenceParam(line *vcardLine) {
	const carriedRank = vcardPreservedPropertyPrefix + "PREF"
	rank := line.paramValues(carriedRank)
	line.removeParams(carriedRank)
	if !line.hasParamValue("TYPE", "PREF") {
		return
	}
	line.removeParamValues("TYPE", "PREF")
	if len(line.paramValues("PREF")) > 0 {
		return
	}
	if len(rank) == 0 {
		rank = []string{"1"}
	}
	line.setParamValues("PREF", rank)
}

// downgradePreferenceParam turns the vCard 4.0 PREF parameter back into the
// vCard 3.0 TYPE=PREF marker. The marker has no rank, so a rank other than 1 is
// carried beside it. Ranks outside RFC 6350 Section 5.3's 1 to 100 are carried
// as written.
func downgradePreferenceParam(line *vcardLine) {
	ranks := line.paramValues("PREF")
	if len(ranks) == 0 {
		return
	}
	rank := strings.TrimSpace(ranks[0])
	line.removeParams("PREF")
	if !line.hasParamValue("TYPE", "PREF") {
		line.setParamValues("TYPE", append(line.paramValues("TYPE"), "PREF"))
	}
	if rank != "1" {
		line.setParamValues(vcardPreservedPropertyPrefix+"PREF", []string{rank})
	}
}

// upgradeBinaryValue rewrites an inline vCard 3.0 binary value as the data: URI
// vCard 4.0 requires.
func upgradeBinaryValue(line *vcardLine, name string) {
	if _, binary := vcardBinaryProperties[name]; !binary {
		return
	}
	if !line.hasParamValue("ENCODING", "B") && !line.hasParamValue("ENCODING", "BASE64") {
		// A reference is the only form RFC 6350 has, so its label is redundant.
		line.removeParamValues("VALUE", "uri")
		return
	}
	mediaType, typeValue := vcardMediaTypeFor(line, name)
	line.removeParams("ENCODING", "MEDIATYPE")
	if typeValue != "" {
		line.removeParamValues("TYPE", typeValue)
	}
	line.removeParams("VALUE")
	line.value = "data:" + mediaType + ";base64," + withoutBase64Whitespace(line.value)
}

// withoutBase64Whitespace drops every white space character from an inline
// base64 value, such as the indentation a folded value keeps after unfolding,
// which a data: URI may not hold (RFC 2397).
func withoutBase64Whitespace(value string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\r', '\n':
			return -1
		}
		return r
	}, value)
}

// downgradeBinaryValue unpacks a vCard 4.0 data: URI into the inline base64
// value and TYPE parameter vCard 3.0 uses.
func downgradeBinaryValue(line *vcardLine, name string) {
	if _, binary := vcardBinaryProperties[name]; !binary {
		return
	}
	if !strings.HasPrefix(strings.ToLower(line.value), "data:") {
		markVCardURIValue(line)
		return
	}
	header, data, found := strings.Cut(line.value[len("data:"):], ",")
	if !found {
		markVCardURIValue(line)
		return
	}
	// RFC 6350 erratum 3845 escapes the comma like any comma in a text value.
	header = strings.TrimSuffix(header, `\`)
	if !strings.HasSuffix(strings.ToLower(header), ";base64") {
		// Only base64 payloads can be expressed as a vCard 3.0 inline value;
		// the rest stay the URI they already are.
		markVCardURIValue(line)
		return
	}
	// RFC 2397 lets parameters such as a file name follow the media type.
	mediaType, _, _ := strings.Cut(header[:len(header)-len(";base64")], ";")
	line.value = data
	line.removeParams("VALUE", "MEDIATYPE")
	line.setParamValues("ENCODING", []string{"b"})
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	if typeValue, ok := vcardBinaryTypeParams[mediaType]; ok {
		line.setParamValues("TYPE", append(line.paramValues("TYPE"), typeValue))
	} else if vcardMediaType.MatchString(mediaType) {
		// A format vCard 3.0 has no name for keeps its media type, which the
		// upgrade reads back, rather than leaving the payload untyped.
		line.setParamValues("TYPE", append(line.paramValues("TYPE"), mediaType))
	}
}

// vcardURIValue matches a value written as a URI, which is the only shape that
// may be labelled VALUE=uri.
var vcardURIValue = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:`)

// markVCardURIValue labels a binary property that carries a URI rather than a
// payload. RFC 2426 Section 4 defaults PHOTO, LOGO, SOUND and KEY to an inline
// binary value, so a vCard 3.0 client reading an unlabelled "https://..." reads
// it as a corrupt image -- while RFC 6350 made the URI the only form, which is
// why nothing in the 4.0 card had to say so.
func markVCardURIValue(line *vcardLine) {
	if !vcardURIValue.MatchString(line.value) {
		return
	}
	line.setParamValues("VALUE", []string{"uri"})
}

// vcardMediaTypeFor resolves the media type of an inline vCard 3.0 binary
// value, returning it with the TYPE value it came from so the caller can drop
// that value from the converted line. A TYPE naming a known format wins over
// one that is a media type already, and both win over a guess from a bare
// name, whatever order the TYPE values are written in.
func vcardMediaTypeFor(line *vcardLine, name string) (mediaType, typeValue string) {
	if values := line.paramValues("MEDIATYPE"); len(values) > 0 {
		if candidate := strings.ToLower(strings.TrimSpace(values[0])); vcardMediaType.MatchString(candidate) {
			return candidate, ""
		}
	}
	types := line.paramValues("TYPE")
	for _, value := range types {
		if known, ok := vcardBinaryMediaTypes[strings.ToUpper(value)]; ok {
			return known, value
		}
	}
	// Some clients write the whole media type as the TYPE value.
	for _, value := range types {
		if candidate := strings.ToLower(value); strings.Contains(candidate, "/") && vcardMediaType.MatchString(candidate) {
			return candidate, value
		}
	}
	prefix := "application/"
	switch name {
	case "PHOTO", "LOGO":
		prefix = "image/"
	case "SOUND":
		prefix = "audio/"
	}
	for _, value := range types {
		if strings.EqualFold(value, "HOME") || strings.EqualFold(value, "WORK") {
			continue
		}
		if candidate := prefix + strings.ToLower(value); vcardMediaType.MatchString(candidate) {
			return candidate, value
		}
	}
	return "application/octet-stream", ""
}

// vcardMediaType matches a media type without parameters (RFC 6838 Section
// 4.2). A data: URI header may carry parameters (RFC 2397), but a TYPE or
// MEDIATYPE value holding ";" or "," is a misread parameter list more often
// than a media type, so only the bare form is written into one.
var vcardMediaType = regexp.MustCompile(`^[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*$`)

// upgradeGeoValue turns the vCard 3.0 "latitude;longitude" pair into the geo:
// URI of vCard 4.0 (RFC 6350 Section 6.5.2).
func upgradeGeoValue(value string) string {
	if hasGeoScheme(value) {
		return value
	}
	return "geo:" + strings.Replace(value, ";", ",", 1)
}

// downgradeGeoValue reads the latitude and longitude of a geo: URI. Altitude
// and the URI's own parameters have no place in a vCard 3.0 pair, and RFC 6350
// erratum 3846 escapes the comma like any comma in a text value.
func downgradeGeoValue(value string) string {
	position := strings.TrimSpace(value)
	if hasGeoScheme(position) {
		position = position[len("geo:"):]
	}
	position, _, _ = strings.Cut(position, ";")
	coordinates := strings.Split(strings.ReplaceAll(position, `\,`, ","), ",")
	if len(coordinates) < 2 {
		return value
	}
	return strings.TrimSpace(coordinates[0]) + ";" + strings.TrimSpace(coordinates[1])
}

func hasGeoScheme(value string) bool {
	value = strings.TrimSpace(value)
	return len(value) >= len("geo:") && strings.EqualFold(value[:len("geo:")], "geo:")
}

// upgradeTimeZone gives a vCard 3.0 offset the type vCard 4.0 needs to read it
// as one: RFC 2426 Section 3.4.1 defaults TZ to a UTC offset, RFC 6350 Section
// 6.5.1 to text, and writes the offset without a colon.
func upgradeTimeZone(line *vcardLine) {
	switch {
	case line.hasParamValue("VALUE", "utc-offset"):
		if offset, ok := basicUTCOffset(line.value); ok {
			line.value = offset
		}
	case len(line.paramValues("VALUE")) > 0:
	default:
		if offset, ok := basicUTCOffset(line.value); ok {
			line.value = offset
			line.setParamValues("VALUE", []string{"utc-offset"})
		}
	}
}

// downgradeTimeZone is the reverse of upgradeTimeZone.
func downgradeTimeZone(line *vcardLine) {
	switch {
	case line.hasParamValue("VALUE", "utc-offset"):
		if match := basicOffset.FindStringSubmatch(strings.TrimSpace(line.value)); match != nil {
			line.value = match[1] + match[2] + ":" + minutesOrZero(match[3])
		}
		line.removeParams("VALUE")
	case len(line.paramValues("VALUE")) == 0:
		line.setParamValues("VALUE", []string{"text"})
	}
}

func basicUTCOffset(value string) (string, bool) {
	match := extendedOffset.FindStringSubmatch(strings.TrimSpace(value))
	if match == nil {
		return "", false
	}
	return match[1] + match[2] + match[3], true
}

func minutesOrZero(minutes string) string {
	if minutes == "" {
		return "00"
	}
	return minutes
}

// upgradeDateValue maps a vCard 3.0 date or timestamp to the basic ISO 8601
// form of vCard 4.0.
func upgradeDateValue(line *vcardLine, name string) {
	line.value = compactVCardDateTime(line.value)
	if name == "REV" && line.value != "" && !strings.Contains(line.value, "T") {
		// RFC 6350 Section 6.7.4: REV is a timestamp, which a date is not.
		line.value += "T000000Z"
	}
	// Apple has no year-less date, so it writes a stand-in year and names it;
	// a 4.0 reader would show that year as the birth year.
	standIn := line.paramValues("X-APPLE-OMIT-YEAR")
	if len(standIn) == 0 || len(line.value) < 8 || !basicDateRe.MatchString(line.value[:8]) {
		return
	}
	if line.value[:4] == strings.TrimSpace(standIn[0]) {
		line.value = "--" + line.value[4:]
		line.removeParams("X-APPLE-OMIT-YEAR")
	}
}

// compactVCardDateTime rewrites an ISO 8601 extended date, time or timestamp in
// the basic form. A value in any other shape is returned as it was, so a
// conversion never leaves the two halves of a timestamp in different forms.
func compactVCardDateTime(value string) string {
	date, timeOfDay, hasTime := strings.Cut(value, "T")
	if match := extendedDateRe.FindStringSubmatch(date); match != nil {
		date = match[1] + match[2] + match[3]
	} else if match := extendedMonthDayRe.FindStringSubmatch(date); match != nil {
		date = "--" + match[1] + match[2]
	} else if hasTime && date != "" {
		return value
	}
	if !hasTime {
		return date
	}
	match := extendedTimeRe.FindStringSubmatch(timeOfDay)
	if match == nil {
		return value
	}
	zone := strings.Replace(match[4], ":", "", 1)
	return date + "T" + match[1] + match[2] + match[3] + zone
}

// expandVCardDateTime rewrites an ISO 8601 basic date, time or timestamp in the
// extended form, with the same all-or-nothing rule as compactVCardDateTime.
func expandVCardDateTime(value string) string {
	date, timeOfDay, hasTime := strings.Cut(value, "T")
	if match := basicDateRe.FindStringSubmatch(date); match != nil {
		date = match[1] + "-" + match[2] + "-" + match[3]
	} else if match := basicMonthDayRe.FindStringSubmatch(date); match != nil {
		date = "--" + match[1] + "-" + match[2]
	} else if hasTime && date != "" {
		return value
	}
	if !hasTime {
		return date
	}
	match := basicTimeRe.FindStringSubmatch(timeOfDay)
	if match == nil {
		return value
	}
	extended := match[1]
	if match[2] != "" {
		extended += ":" + match[2]
		if match[3] != "" {
			extended += ":" + match[3]
		}
	}
	zone := match[4]
	if len(zone) == 5 {
		zone = zone[:3] + ":" + zone[3:]
	}
	return date + "T" + extended + zone
}
