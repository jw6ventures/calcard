package dav

import (
	"errors"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
	"golang.org/x/text/cases"
)

var supportedCardDAVFilterProps = map[string]struct{}{
	"ADR":          {},
	"ANNIVERSARY":  {},
	"BDAY":         {},
	"CATEGORIES":   {},
	"EMAIL":        {},
	"FBURL":        {},
	"FN":           {},
	"GENDER":       {},
	"GEO":          {},
	"IMPP":         {},
	"KIND":         {},
	"KEY":          {},
	"LANG":         {},
	"LOGO":         {},
	"MEMBER":       {},
	"N":            {},
	"NICKNAME":     {},
	"NOTE":         {},
	"ORG":          {},
	"PHOTO":        {},
	"PRODID":       {},
	"RELATED":      {},
	"REV":          {},
	"ROLE":         {},
	"SOUND":        {},
	"SOURCE":       {},
	"TEL":          {},
	"TITLE":        {},
	"TZ":           {},
	"UID":          {},
	"URL":          {},
	"XML":          {},
	"CALADRURI":    {},
	"CALURI":       {},
	"CLIENTPIDMAP": {},
}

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
	_, ok := supportedCardDAVCollations[strings.ToLower(strings.TrimSpace(m.Collation))]
	return ok
}

func validateCardFilter(filter *cardFilter) error {
	if filter == nil {
		return nil
	}
	for _, propFilter := range filter.PropFilter {
		name := strings.ToUpper(strings.TrimSpace(propFilter.Name))
		baseName := vcardPropertyBaseName(name)
		// Allow standard vCard properties from the allowlist and any X- extension
		// properties (RFC 6352 Section 8.5: servers MAY support non-standard properties).
		if _, ok := supportedCardDAVFilterProps[baseName]; !ok && !strings.HasPrefix(baseName, "X-") {
			return errUnsupportedCardFilter
		}
		if propFilter.TextMatch != nil && !collationSupported(propFilter.TextMatch) {
			return errUnsupportedCardCollation
		}
		for _, paramFilter := range propFilter.ParamFilter {
			paramName := strings.ToUpper(strings.TrimSpace(paramFilter.Name))
			if _, ok := supportedCardDAVFilterParams[paramName]; !ok {
				return errUnsupportedCardFilter
			}
			if paramFilter.TextMatch != nil && !collationSupported(paramFilter.TextMatch) {
				return errUnsupportedCardCollation
			}
		}
	}
	return nil
}

var supportedCardDAVFilterParams = map[string]struct{}{
	"TYPE":      {},
	"VALUE":     {},
	"PREF":      {},
	"LANGUAGE":  {},
	"ALTID":     {},
	"PID":       {},
	"MEDIATYPE": {},
	"CALSCALE":  {},
	"SORT-AS":   {},
	"GEO":       {},
	"TZ":        {},
}

func parseVCardProperties(raw string) []vcardProperty {
	lines := vcard.ContentLines(raw)
	props := make([]vcardProperty, 0, len(lines))
	for _, text := range lines {
		text = strings.TrimSpace(text)
		if isVCardEnvelope(text) {
			continue
		}
		line, ok := vcard.ParseLine(text)
		if !ok {
			continue
		}
		params := make(map[string][]string, len(line.Params))
		for _, param := range line.Params {
			key, _, hasValue := strings.Cut(param, "=")
			name := strings.ToUpper(strings.TrimSpace(key))
			if name == "" {
				continue
			}
			if !hasValue { // vCard 2.1 bare parameter, kept as before
				params[name] = append(params[name], "")
			} else if _, seen := params[name]; !seen {
				params[name] = line.ParamValues(name) // splits on quote-aware commas, unquotes
			}
		}
		props = append(props, vcardProperty{Name: vcardLineName(line), Params: params, Value: line.Value})
	}
	return props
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
		match.asciiFold = strings.ToLower(strings.TrimSpace(match.Collation)) == "i;ascii-casemap"
		match.foldedText = foldText(strings.TrimSpace(match.Text), match.asciiFold)
		match.matchType = strings.ToLower(strings.TrimSpace(match.MatchType))
		match.negate = strings.EqualFold(strings.TrimSpace(match.NegateCondition), "yes")
	}
	filter.allOf = strings.EqualFold(strings.TrimSpace(filter.Test), "allof")
	for i := range filter.PropFilter {
		pf := &filter.PropFilter[i]
		pf.target = strings.ToUpper(strings.TrimSpace(pf.Name))
		pf.allOf = strings.EqualFold(strings.TrimSpace(pf.Test), "allof")
		prepare(pf.TextMatch)
		for j := range pf.ParamFilter {
			param := &pf.ParamFilter[j]
			param.target = strings.ToUpper(strings.TrimSpace(param.Name))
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

func contactMatchesCardFilter(contact store.Contact, filter *cardFilter) bool {
	if filter == nil || len(filter.PropFilter) == 0 {
		return true
	}
	props := parseVCardProperties(contact.RawVCard)
	return combineChecks(filter.allOf, len(filter.PropFilter), func(i int) bool {
		return matchesCardPropFilter(props, &filter.PropFilter[i])
	})
}

func matchesCardPropFilter(props []vcardProperty, filter *cardPropFilter) bool {
	defined, matched := false, false
	for i := range props {
		if !vcardNameMatches(props[i].Name, filter.target) {
			continue
		}
		defined = true
		if filter.IsNotDefined != nil || matchesCardProp(&props[i], filter) {
			matched = filter.IsNotDefined == nil
			break
		}
	}
	if filter.IsNotDefined != nil {
		return !defined
	}
	return matched
}

func matchesCardProp(prop *vcardProperty, filter *cardPropFilter) bool {
	offset := 0
	if filter.TextMatch != nil {
		offset = 1
	}
	n := offset + len(filter.ParamFilter)
	if n == 0 {
		return true
	}
	return combineChecks(filter.allOf, n, func(i int) bool {
		if i < offset {
			return matchTextValue(prop.Value, filter.TextMatch)
		}
		return matchesCardParamFilter(prop, &filter.ParamFilter[i-offset])
	})
}

func matchesCardParamFilter(prop *vcardProperty, filter *cardParamFilter) bool {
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
	for _, value := range values {
		if matchTextValue(value, filter.TextMatch) {
			return true
		}
	}
	return false
}
