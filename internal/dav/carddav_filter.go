package dav

import (
	"context"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
	"golang.org/x/text/cases"
)

var supportedCardDAVFilterProps = nameSet(
	"ADR", "ANNIVERSARY", "BDAY", "CALADRURI", "CALURI", "CATEGORIES", "CLIENTPIDMAP", "EMAIL", "FBURL", "FN", "GENDER", "GEO", "IMPP", "KEY", "KIND", "LANG", "LOGO", "MEMBER", "N", "NICKNAME", "NOTE", "ORG", "PHOTO", "PRODID", "RELATED", "REV", "ROLE", "SOUND", "SOURCE", "TEL", "TITLE", "TZ", "UID", "URL", "XML",
)

// cardDAVTextProps are the supportedCardDAVFilterProps whose value is TEXT, and
// so backslash-escaped, when no VALUE parameter says otherwise. A property that
// is text in either vCard 3.0 or 4.0 is TEXT whatever the card's version.
var cardDAVTextProps = nameSet(
	"ADR", "CATEGORIES", "EMAIL", "FN", "GENDER", "KIND", "N", "NICKNAME", "NOTE", "ORG", "PRODID", "ROLE", "TEL", "TITLE", "TZ", "UID", "XML",
)

type vcardProperty struct {
	Name   string              // upper-cased, group prefix kept
	Params map[string][]string // upper-cased names, unquoted values
	Value  string
}

func isVCardEnvelope(text string) bool {
	upper := strings.ToUpper(text)
	return upper == "BEGIN:VCARD" || upper == "END:VCARD"
}

// vcardLineName is the upper-cased property name with its group prefix, the form
// vcardNameMatches compares (RFC 6352 §10.4.2, §10.5.1).
func vcardLineName(line vcard.Line) string {
	if line.Group == "" {
		return strings.ToUpper(line.Name)
	}
	return strings.ToUpper(line.Group + "." + line.Name)
}

var (
	errUnsupportedCardCollation = errors.New("unsupported collation")
	errUnsupportedCardFilter    = errors.New("unsupported filter")
)

// collationSupported reports whether m names a collation CardDAV text-match
// supports (RFC 6352 §8.3).
func collationSupported(m *textMatch) bool {
	return supportedCardDAVCollations.contains(m.normalizedCollation())
}

func validateCardFilter(filter *cardFilter) error {
	if filter == nil {
		return nil
	}
	for _, propFilter := range filter.PropFilter {
		baseName := vcardPropertyBaseName(propFilter.normalizedName())
		// Allow standard vCard properties from the allowlist and any X- extension
		// properties (RFC 6352 Section 8.5: servers MAY support non-standard properties).
		if !supportedCardDAVFilterProps.contains(baseName) && !strings.HasPrefix(baseName, "X-") {
			return errUnsupportedCardFilter
		}
		for i := range propFilter.TextMatch {
			if !collationSupported(&propFilter.TextMatch[i]) {
				return errUnsupportedCardCollation
			}
		}
		for _, paramFilter := range propFilter.ParamFilter {
			if !supportedCardDAVFilterParams.contains(paramFilter.normalizedName()) {
				return errUnsupportedCardFilter
			}
			if paramFilter.TextMatch != nil && !collationSupported(paramFilter.TextMatch) {
				return errUnsupportedCardCollation
			}
		}
	}
	return nil
}

var supportedCardDAVFilterParams = nameSet("TYPE", "VALUE", "PREF", "LANGUAGE", "ALTID", "PID", "MEDIATYPE", "CALSCALE", "SORT-AS", "GEO", "TZ")

// cardFilterCheckInterval is how many content lines, parameters of a line,
// properties or parameter values a card filter reads between looks at the
// request context.
const cardFilterCheckInterval = 256

// parseVCardProperties reads the properties a card filter is judged against,
// stopping with the context's error once ctx ends.
func parseVCardProperties(ctx context.Context, raw string) ([]vcardProperty, error) {
	lines := vcard.ContentLines(raw)
	props := make([]vcardProperty, 0, len(lines))
	for i, text := range lines {
		if i%cardFilterCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		text = strings.TrimSpace(text)
		if isVCardEnvelope(text) {
			continue
		}
		line, ok := vcard.ParseLine(text)
		if !ok {
			continue
		}
		params, err := parseVCardParams(ctx, line.Params)
		if err != nil {
			return nil, err
		}
		props = append(props, vcardProperty{Name: vcardLineName(line), Params: params, Value: line.Value})
	}
	return props, nil
}

// parseVCardParams collects a line's parameter values by upper-cased name, in
// the order they were written.
func parseVCardParams(ctx context.Context, segments []string) (map[string][]string, error) {
	params := make(map[string][]string, len(segments))
	for i, segment := range segments {
		if i > 0 && i%cardFilterCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		key, list, hasValue := strings.Cut(segment, "=")
		name := strings.ToUpper(strings.TrimSpace(key))
		if name == "" {
			continue
		}
		if !hasValue { // vCard 2.1 bare parameter
			params[name] = append(params[name], "")
			continue
		}
		params[name] = vcard.AppendParamValues(params[name], list)
	}
	return params, nil
}

// vcardPropertyBaseName returns the base property name stripping any group
// prefix. For example "X-ABC.TEL" returns "TEL", "TEL" returns "TEL".
func vcardPropertyBaseName(name string) string {
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
		return name[dot+1:]
	}
	return name
}

// vcardNameMatches checks whether a vCard property full name (potentially
// group-prefixed) matches a requested name using RFC 6352 Section 10.4.2/10.5.1
// semantics: an ungrouped request matches both ungrouped and any group-prefixed
// variant; a grouped request matches only that exact group.
func vcardNameMatches(fullName, requested string) bool {
	if fullName == requested {
		return true
	}
	if strings.ContainsRune(requested, '.') {
		return false
	}
	return vcardPropertyBaseName(fullName) == requested
}

// prepareCardFilter resolves, once for the request, everything matching reads
// off the filter: folded search text, collation, match type, negation, upper-
// cased names and test modes. The decoded filter belongs exclusively to this
// request.
func prepareCardFilter(filter *cardFilter) {
	if filter == nil {
		return
	}
	prepare := func(match *textMatch) {
		if match == nil {
			return
		}
		match.asciiFold = match.normalizedCollation() == "i;ascii-casemap"
		match.foldedText = foldText(strings.TrimSpace(match.Text), match.asciiFold)
		match.matchType = strings.ToLower(strings.TrimSpace(match.MatchType))
		match.negate = strings.EqualFold(strings.TrimSpace(match.NegateCondition), "yes")
	}
	filter.allOf = strings.EqualFold(strings.TrimSpace(filter.Test), "allof")
	for i := range filter.PropFilter {
		pf := &filter.PropFilter[i]
		pf.target = pf.normalizedName()
		pf.allOf = strings.EqualFold(strings.TrimSpace(pf.Test), "allof")
		for j := range pf.TextMatch {
			prepare(&pf.TextMatch[j])
		}
		for j := range pf.ParamFilter {
			param := &pf.ParamFilter[j]
			param.target = param.normalizedName()
			prepare(param.TextMatch)
		}
	}
}

// foldText applies the case folding of a text-match's collation: ASCII-only
// for "i;ascii-casemap" (RFC 4790), Unicode case folding otherwise (RFC 5051).
func foldText(s string, ascii bool) string {
	if ascii {
		return asciiCasemapFold(s)
	}
	return cases.Fold().String(s)
}

// matchTextValue applies a text-match prepareCardFilter has prepared.
func matchTextValue(value string, tm *textMatch) bool {
	if tm == nil {
		return true
	}
	candidate := foldText(value, tm.asciiFold)
	var matches bool
	switch tm.matchType {
	case "equals":
		matches = candidate == tm.foldedText
	case "starts-with":
		matches = strings.HasPrefix(candidate, tm.foldedText)
	case "ends-with":
		matches = strings.HasSuffix(candidate, tm.foldedText)
	default: // "", "contains" and unknown
		matches = strings.Contains(candidate, tm.foldedText)
	}
	return matches != tm.negate
}

// combineChecks is allOf: every check holds; otherwise any holds. The caller
// owns the empty case.
func combineChecks(allOf bool, n int, check func(i int) bool) bool {
	for i := 0; i < n; i++ {
		if check(i) != allOf {
			return !allOf
		}
	}
	return allOf
}

// contactMatchesCardFilter judges a card by filter. It fails with the context's
// error once ctx ends, which leaves the card unjudged rather than unmatched.
func contactMatchesCardFilter(ctx context.Context, contact store.Contact, filter *cardFilter) (bool, error) {
	if filter == nil || len(filter.PropFilter) == 0 {
		return true, nil
	}
	props, err := parseVCardProperties(ctx, contact.RawVCard)
	if err != nil {
		return false, err
	}
	matched := combineChecks(filter.allOf, len(filter.PropFilter), func(i int) bool {
		return matchesCardPropFilter(ctx, props, &filter.PropFilter[i])
	})
	// Matching gives up without a verdict once ctx ends.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return matched, nil
}

// matchesCardPropFilter's answer, like those of the matchers it calls, means
// nothing once ctx has ended; contactMatchesCardFilter discards it.
func matchesCardPropFilter(ctx context.Context, props []vcardProperty, filter *cardPropFilter) bool {
	defined, matched := false, false
	for i := range props {
		if i%cardFilterCheckInterval == 0 && ctx.Err() != nil {
			return false
		}
		if !vcardNameMatches(props[i].Name, filter.target) {
			continue
		}
		defined = true
		if filter.IsNotDefined != nil || matchesCardProp(ctx, &props[i], filter) {
			matched = filter.IsNotDefined == nil
			break
		}
	}
	if filter.IsNotDefined != nil {
		return !defined
	}
	return matched
}

// cardTextMatchValue is the value a prop-filter's text-match is applied to: the
// text a TEXT value represents, with the separators of a structured or list
// value kept, and any other value as stored.
func cardTextMatchValue(prop *vcardProperty) string {
	if isCardTextProperty(prop) {
		return vcard.UnescapeText(prop.Value)
	}
	return prop.Value
}

func isCardTextProperty(prop *vcardProperty) bool {
	if valueType := prop.Params["VALUE"]; len(valueType) > 0 {
		return strings.EqualFold(valueType[0], "TEXT")
	}
	name := vcardPropertyBaseName(prop.Name)
	return cardDAVTextProps.contains(name) || strings.HasPrefix(name, "X-")
}

func matchesCardProp(ctx context.Context, prop *vcardProperty, filter *cardPropFilter) bool {
	textMatches := len(filter.TextMatch)
	n := textMatches + len(filter.ParamFilter)
	if n == 0 {
		return true
	}
	var value string
	if textMatches > 0 {
		value = cardTextMatchValue(prop)
	}
	return combineChecks(filter.allOf, n, func(i int) bool {
		if i < textMatches {
			// Each text-match folds the whole value again.
			if i > 0 && ctx.Err() != nil {
				return false
			}
			return matchTextValue(value, &filter.TextMatch[i])
		}
		return matchesCardParamFilter(ctx, prop, &filter.ParamFilter[i-textMatches])
	})
}

func matchesCardParamFilter(ctx context.Context, prop *vcardProperty, filter *cardParamFilter) bool {
	values := prop.Params[filter.target]
	if filter.IsNotDefined != nil {
		return len(values) == 0
	}
	if len(values) == 0 {
		return false
	}
	if filter.TextMatch == nil {
		return true
	}
	for i, value := range values {
		if i%cardFilterCheckInterval == 0 && ctx.Err() != nil {
			return false
		}
		if matchTextValue(value, filter.TextMatch) {
			return true
		}
	}
	return false
}

// cardFilterBodyTerms names text every card filter matches holds, for
// store.ContactRepository.ListMetadataForBookPageAfterWithTerms to look for:
// a property value of the card, as stored or unescaped, contains one of terms,
// ASCII case aside. A text-match is applied to one or the other
// (cardTextMatchValue), and the store marks a card holding a term in either, so
// the terms do not depend on which. It reports false for a filter that can
// match a card holding no such term: one matching by a property's absence, by
// a negated or empty text-match, by a parameter alone, or by text the store
// cannot compare as the collation folds it.
func cardFilterBodyTerms(filter *cardFilter) ([]string, bool) {
	if filter == nil || len(filter.PropFilter) == 0 {
		return nil, false
	}
	if filter.allOf {
		return firstBodyTerms(filter.PropFilter, cardPropFilterBodyTerms)
	}
	return allBodyTerms(filter.PropFilter, cardPropFilterBodyTerms)
}

// cardPropFilterBodyTerms is cardFilterBodyTerms for one prop-filter, which
// its text-matches alone constrain: under anyof, a param-filter beside them
// lets a property holding none of their terms match.
func cardPropFilterBodyTerms(filter *cardPropFilter) ([]string, bool) {
	switch {
	case filter.IsNotDefined != nil || len(filter.TextMatch) == 0:
		return nil, false
	case filter.allOf:
		return firstBodyTerms(filter.TextMatch, textMatchBodyTerms)
	case len(filter.ParamFilter) > 0:
		return nil, false
	}
	return allBodyTerms(filter.TextMatch, textMatchBodyTerms)
}

// firstBodyTerms is the body terms of conditions a match satisfies all of,
// for which those of any one suffice.
func firstBodyTerms[T any](conditions []T, bodyTerms func(*T) ([]string, bool)) ([]string, bool) {
	for i := range conditions {
		if terms, ok := bodyTerms(&conditions[i]); ok {
			return terms, true
		}
	}
	return nil, false
}

// allBodyTerms is the body terms of conditions a match satisfies any of: those
// of every one, and none where one condition has none.
func allBodyTerms[T any](conditions []T, bodyTerms func(*T) ([]string, bool)) ([]string, bool) {
	var all []string
	for i := range conditions {
		terms, ok := bodyTerms(&conditions[i])
		if !ok {
			return nil, false
		}
		all = append(all, terms...)
	}
	slices.Sort(all)
	return slices.Compact(all), true
}

// textMatchBodyTerms names what a value matching match holds, the value being
// the one compared, unescaped if it is TEXT. The terms are the text searched
// for, never an escaped spelling of it: a value may escape any character, and
// the store undoes the escapes.
//
// Every match type requires the folded value to contain the folded text.
// Under i;ascii-casemap the fold maps ASCII letters alone, so the value
// contains the text ASCII case aside. Under i;unicode-casemap the text is
// pushed down only when it folds to ASCII: cases.Fold maps one character at a
// time, each ASCII character to its lowercase form and every non-ASCII
// character but those of unicodeFoldsIntoASCII to non-empty non-ASCII text,
// so the run of the folded value holding the text is the fold of a run of the
// value made of ASCII characters and of those characters. Either the value
// holds the text ASCII case aside, or it holds one of those characters whose
// fold shares a character with the text.
func textMatchBodyTerms(match *textMatch) ([]string, bool) {
	text := match.foldedText
	if match.negate || text == "" || !utf8.ValidString(text) || strings.IndexByte(text, 0) >= 0 {
		return nil, false
	}
	if match.asciiFold {
		return []string{text}, true
	}
	if !isASCII(text) {
		return nil, false
	}
	terms := []string{text}
	for _, char := range unicodeFoldsIntoASCII {
		if strings.ContainsAny(foldText(char, false), text) {
			terms = append(terms, char)
		}
	}
	return terms, true
}

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// unicodeFoldsIntoASCII lists every non-ASCII character whose Unicode case
// folding (cases.Fold) holds an ASCII character or is empty: KELVIN SIGN
// folds to "k", LONG S to "s", the sharp s to "ss", the dotted capital I to
// "i" and a combining dot, the Latin ligatures to their letters. A value
// holding one may match ASCII text it does not hold.
var unicodeFoldsIntoASCII = []string{
	"\u00DF", "\u0130", "\u0149", "\u017F", "\u01F0",
	"\u1E96", "\u1E97", "\u1E98", "\u1E99", "\u1E9A", "\u1E9E",
	"\u212A",
	"\uFB00", "\uFB01", "\uFB02", "\uFB03", "\uFB04", "\uFB05", "\uFB06",
}
