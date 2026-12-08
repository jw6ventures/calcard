package dav

import (
	"errors"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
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
			return errors.New("unsupported filter")
		}
		if propFilter.TextMatch != nil {
			if _, ok := supportedCardDAVCollations[strings.ToLower(strings.TrimSpace(propFilter.TextMatch.Collation))]; !ok {
				return errors.New("unsupported collation")
			}
		}
		for _, paramFilter := range propFilter.ParamFilter {
			paramName := strings.ToUpper(strings.TrimSpace(paramFilter.Name))
			if _, ok := supportedCardDAVFilterParams[paramName]; !ok {
				return errors.New("unsupported filter")
			}
			if paramFilter.TextMatch == nil {
				continue
			}
			if _, ok := supportedCardDAVCollations[strings.ToLower(strings.TrimSpace(paramFilter.TextMatch.Collation))]; !ok {
				return errors.New("unsupported collation")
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

// prepareCardFilter folds search text once for the request, including parameter
// matches. The decoded filter belongs exclusively to this request.
func prepareCardFilter(filter *cardFilter) {
	if filter == nil {
		return
	}
	prepare := func(match *textMatch) {
		if match != nil {
			folded := collationFold(strings.TrimSpace(match.Text), match.Collation)
			match.foldedText = &folded
		}
	}
	for _, prop := range filter.PropFilter {
		prepare(prop.TextMatch)
		for _, param := range prop.ParamFilter {
			prepare(param.TextMatch)
		}
	}
}

func matchTextValue(value string, textMatch *textMatch) bool {
	if textMatch == nil {
		return true
	}
	collation := ""
	if textMatch.Collation != "" {
		collation = textMatch.Collation
	}
	candidate := collationFold(value, collation)
	var needle string
	if textMatch.foldedText != nil {
		needle = *textMatch.foldedText
	} else {
		needle = collationFold(strings.TrimSpace(textMatch.Text), collation)
	}
	matchType := strings.ToLower(strings.TrimSpace(textMatch.MatchType))
	matches := false
	switch matchType {
	case "", "contains":
		matches = strings.Contains(candidate, needle)
	case "equals":
		matches = candidate == needle
	case "starts-with":
		matches = strings.HasPrefix(candidate, needle)
	case "ends-with":
		matches = strings.HasSuffix(candidate, needle)
	default:
		matches = strings.Contains(candidate, needle)
	}
	if strings.EqualFold(strings.TrimSpace(textMatch.NegateCondition), "yes") {
		return !matches
	}
	return matches
}

func contactMatchesCardFilter(contact store.Contact, filter *cardFilter) bool {
	if filter == nil || len(filter.PropFilter) == 0 {
		return true
	}
	props := parseVCardProperties(contact.RawVCard)
	matches := make([]bool, 0, len(filter.PropFilter))
	for _, propFilter := range filter.PropFilter {
		matches = append(matches, matchesCardPropFilter(props, propFilter))
	}
	if strings.EqualFold(strings.TrimSpace(filter.Test), "allof") {
		for _, matched := range matches {
			if !matched {
				return false
			}
		}
		return true
	}
	for _, matched := range matches {
		if matched {
			return true
		}
	}
	return false
}

func matchesCardPropFilter(props []vcardProperty, filter cardPropFilter) bool {
	target := strings.ToUpper(strings.TrimSpace(filter.Name))
	candidates := make([]vcardProperty, 0, len(props))
	for _, prop := range props {
		if vcardNameMatches(prop.Name, target) {
			candidates = append(candidates, prop)
		}
	}
	if filter.IsNotDefined != nil {
		return len(candidates) == 0
	}
	if len(candidates) == 0 {
		return false
	}
	for _, prop := range candidates {
		if matchesCardProp(prop, filter) {
			return true
		}
	}
	return false
}

func matchesCardProp(prop vcardProperty, filter cardPropFilter) bool {
	var checks []bool
	if filter.TextMatch != nil {
		checks = append(checks, matchTextValue(prop.Value, filter.TextMatch))
	}
	for _, paramFilter := range filter.ParamFilter {
		checks = append(checks, matchesCardParamFilter(prop, paramFilter))
	}
	if len(checks) == 0 {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(filter.Test), "allof") {
		for _, matched := range checks {
			if !matched {
				return false
			}
		}
		return true
	}
	for _, matched := range checks {
		if matched {
			return true
		}
	}
	return false
}

func matchesCardParamFilter(prop vcardProperty, filter cardParamFilter) bool {
	name := strings.ToUpper(strings.TrimSpace(filter.Name))
	values := prop.Params[name]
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
