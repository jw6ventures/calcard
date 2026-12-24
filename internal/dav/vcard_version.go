package dav

import (
	"context"
	"errors"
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
var vcard3OnlyProperties = nameSet("AGENT", "CLASS", "LABEL", "MAILER", "NAME", "PROFILE", "SORT-STRING")

// Properties RFC 6350 and the registrations after it (RFC 6474, RFC 6715, RFC
// 8605) introduced that RFC 2426 has no equivalent for, not even a conventional
// X- name, so a downgrade carries them the same way.
var vcard4OnlyProperties = nameSet("BIRTHPLACE", "CLIENTPIDMAP", "CONTACT-URI", "DEATHDATE", "DEATHPLACE", "EXPERTISE", "HOBBY", "INTEREST", "LANG", "ORG-DIRECTORY", "RELATED", "XML")

// Of the carried properties, the ones whose value is a date, which is mapped
// between the two ISO 8601 forms on the way.
var vcardCarriedDateProperties = nameSet("DEATHDATE")

// vCard 3.0 allows one N and one FN, while vCard 4.0 allows alternatives of
// them that share an ALTID (RFC 6350 Section 5.4) and any number of FN. The
// first stays the 3.0 property and the others are carried. An N is restored
// only as an alternative, since RFC 6350 Section 6.2.2 allows no other second N.
var vcardAlternativeProperties = nameSet("FN", "N")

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
func restoreVCardProperty(line *vcardLine, upperName string, named icalNameSet) bool {
	if !strings.HasPrefix(upperName, vcardPreservedPropertyPrefix) {
		return false
	}
	if !named.contains(upperName[len(vcardPreservedPropertyPrefix):]) {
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

// errVCardConversionRefused reports a card that cannot be mapped onto the
// requested version, which is the CARDDAV:supported-address-data-conversion
// precondition.
var errVCardConversionRefused = errors.New("vCard cannot be converted to the requested version")

// vcardConversionCheckInterval is how many content lines are converted between
// looks at the request context.
const vcardConversionCheckInterval = 256

// convertVCardVersionContext rewrites raw into the requested vCard version for
// a caller with a request to answer: it stops with the context's error once
// the request is cancelled, and reports errVCardConversionRefused when the
// stored data cannot be mapped onto that version at all, which is the
// CARDDAV:supported-address-data-conversion precondition.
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
	return (source == vcard.Version30 && target == vcard.Version40) || (source == vcard.Version40 && target == vcard.Version30)
}

// convertVCardVersionFrom is convertVCardVersionContext for a caller that has
// already read raw's VERSION as source, so the card is not parsed again just
// to learn it.
func convertVCardVersionFrom(ctx context.Context, raw, source, target string) (string, error) {
	target = strings.TrimSpace(target)
	if source == target {
		return raw, nil
	}

	convert := vcardLineConversion(source, target)
	if convert == nil {
		return "", errVCardConversionRefused
	}

	card, err := convertContentLines(ctx, raw, convert)
	if err != nil {
		return "", err
	}
	converted := serializeVCardLines(versionLineAfterBegin(fillRequiredName(card, target), target))
	// Judged against the card that was stored, not against the target version
	// alone: a card already invalid in its own version is handed back converted
	// as far as it goes. A *valid* card that will not convert is the real
	// CARDDAV:supported-address-data-conversion precondition, and with the
	// repairs above nothing should reach it -- which is what makes this worth
	// checking rather than assuming.
	if validateVCardForVersion(converted, target) != nil && validateVCardForVersion(raw, source) == nil {
		return "", errVCardConversionRefused
	}
	return converted, nil
}

// vcardLineConversion is the conversion of one card's lines, in order, from
// source to target, or nil when there is none.
func vcardLineConversion(source, target string) func(vcardLine) vcardLine {
	switch {
	case source == vcard.Version30 && target == vcard.Version40:
		return upgradeVCardLine
	case source == vcard.Version40 && target == vcard.Version30:
		return newVCardDowngrader()
	default:
		return nil
	}
}

// storedLinesServedAs pairs each line of raw, a stored card, with the form a
// client reading the card as version is served it in.
func storedLinesServedAs(ctx context.Context, raw, version string) ([]vcard.StoredLine, error) {
	texts := vcard.ContentLines(raw)
	served := texts
	source, err := storedVCardVersion(raw)
	if convert := vcardLineConversion(source, version); err == nil && convert != nil {
		card, err := convertContentLines(ctx, raw, convert)
		if err != nil {
			return nil, err
		}
		// One line per non-blank line of raw, in the same order.
		served = card.lines
	}
	lines := make([]vcard.StoredLine, len(texts))
	for i := range texts {
		lines[i] = vcard.StoredLine{Text: texts[i], Served: served[i]}
	}
	return lines, nil
}

// fillRequiredName derives the name property target requires and card lacks.
// Rewriting content lines one at a time cannot produce a property the source
// version never had, and the two versions do not require the same ones.
func fillRequiredName(card convertedCard, target string) []string {
	out := card.lines
	if target == vcard.Version30 && card.formatted.seen {
		out = card.structured.fill(out, "N", structuredNameFromFormatted(card.formatted.line.value))
	}
	if target == vcard.Version40 && card.structured.seen {
		out = card.formatted.fill(out, "FN", formattedNameFromStructured(card.structured.line.value))
	}
	return out
}

// serializeVCardLines writes lines as folded content lines.
func serializeVCardLines(lines []string) string {
	var folded strings.Builder
	for _, line := range lines {
		vcard.WriteLine(&folded, line)
	}
	return folded.String()
}

// convertedCard is the content lines of a card after conversion, with the FN
// and N the conversion wrote.
type convertedCard struct {
	lines                 []string
	formatted, structured derivedName
}

// convertContentLines converts every content line of raw, checking the
// context as it goes.
func convertContentLines(ctx context.Context, raw string, convert func(vcardLine) vcardLine) (convertedCard, error) {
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
		converted := convert(parsed)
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
		return "", errors.New("no VERSION property found in vCard data")
	case 1:
		if versions[0] == "" {
			return "", errors.New("empty VERSION property")
		}
		return versions[0], nil
	default:
		return "", errors.New("multiple VERSION properties found in vCard data")
	}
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

// structuralLine answers the lines every conversion treats alike: BEGIN and
// END pass through, and VERSION becomes version. ok is false for any other.
func structuralLine(line vcardLine, name, version string) (vcardLine, bool) {
	switch name {
	case "BEGIN", "END":
		return line, true
	case "VERSION":
		return vcardLine{name: line.name, value: version}, true
	}
	return line, false
}

// isDateValue reports whether line, named name, carries a date value of one
// of the dates properties rather than one written as free text.
func isDateValue(line *vcardLine, dates icalNameSet, name string) bool {
	return dates.contains(name) && !line.hasParamValue("VALUE", "TEXT")
}

func upgradeVCardLine(line vcardLine) vcardLine {
	name := strings.ToUpper(line.name)
	if structural, ok := structuralLine(line, name, vcard.Version40); ok {
		return structural
	}
	// Carried and restored verbatim: the value means nothing to this version,
	// so any rewriting below would only corrupt what the other version reads.
	if vcard3OnlyProperties.contains(name) {
		line.name = vcardPreservedPropertyPrefix + line.name
		return line
	}
	if name == vcardPreservedPropertyPrefix+"N" && len(line.paramValues("ALTID")) == 0 {
		return line
	}
	if restoreVCardProperty(&line, name, vcardAlternativeProperties) {
		return line
	}
	if restoreVCardProperty(&line, name, vcard4OnlyProperties) {
		if isDateValue(&line, vcardCarriedDateProperties, strings.ToUpper(line.name)) {
			line.value = compactVCardDateTime(line.value)
		}
		return line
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
	return line
}

// newVCardDowngrader returns the line conversion for a 4.0 card. It keeps the
// N and FN it has already passed, since which one stays the property depends on
// the lines before it.
func newVCardDowngrader() func(vcardLine) vcardLine {
	seen := map[string]struct{}{}
	return func(line vcardLine) vcardLine {
		name := strings.ToUpper(line.name)
		if vcardAlternativeProperties.contains(name) {
			if _, repeated := seen[name]; repeated {
				line.name = vcardPreservedPropertyPrefix + line.name
				return line
			}
			seen[name] = struct{}{}
		}
		return downgradeVCardLine(line)
	}
}

func downgradeVCardLine(line vcardLine) vcardLine {
	name := strings.ToUpper(line.name)
	if structural, ok := structuralLine(line, name, vcard.Version30); ok {
		return structural
	}
	// Carried and restored verbatim, as on the upgrade path above.
	if vcard4OnlyProperties.contains(name) {
		if isDateValue(&line, vcardCarriedDateProperties, name) {
			line.value = expandVCardDateTime(line.value)
		}
		line.name = vcardPreservedPropertyPrefix + line.name
		return line
	}
	if restoreVCardProperty(&line, name, vcard3OnlyProperties) {
		return line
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
	return line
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
		if isDateValue(line, vcardDateProperties, name) {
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
		if isDateValue(line, vcardDateProperties, name) {
			line.value = expandVCardDateTime(line.value)
			standInYear(line)
		}
	}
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
