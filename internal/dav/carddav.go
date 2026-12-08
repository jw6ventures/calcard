package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
	"golang.org/x/text/cases"
)

var supportedCardDAVCollations = map[string]struct{}{
	"":                  {},
	"default":           {},
	"i;ascii-casemap":   {},
	"i;unicode-casemap": {},
}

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

func validateAddressDataRequest(query *addressDataQuery) error {
	if query == nil {
		return nil
	}
	contentType := strings.ToLower(strings.TrimSpace(query.ContentType))
	version := strings.TrimSpace(query.Version)
	if contentType != "" && contentType != "text/vcard" {
		return fmt.Errorf("unsupported address-data type")
	}
	if version != "" && version != "3.0" && version != "4.0" {
		return fmt.Errorf("unsupported address-data version")
	}
	return nil
}

func extractVCardVersion(raw string) (string, error) {
	lines := ical.UnfoldLines(raw)
	version := ""
	versionCount := 0
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		upper := strings.ToUpper(line)
		if !strings.HasPrefix(upper, "VERSION:") {
			continue
		}
		versionCount++
		version = strings.TrimSpace(line[len("VERSION:"):])
	}
	switch versionCount {
	case 0:
		return "", fmt.Errorf("no VERSION property found in vCard data")
	case 1:
		if version == "" {
			return "", fmt.Errorf("empty VERSION property")
		}
		return version, nil
	default:
		return "", fmt.Errorf("multiple VERSION properties found in vCard data")
	}
}

// addressDataForQuery returns the vCard data a CARDDAV:address-data request
// should receive, converting the stored copy when the client asked for the
// other advertised version. The conversion runs under ctx, so a request whose
// client went away or whose deadline passed stops converting and reports the
// context's error. It reports false, with no error, for the
// CARDDAV:supported-address-data-conversion precondition (RFC 6352 §8.7).
func addressDataForQuery(ctx context.Context, raw string, query *addressDataQuery) (string, bool, error) {
	if query == nil {
		return raw, true, nil
	}
	version := strings.TrimSpace(query.Version)
	if version == "" {
		return raw, true, nil
	}
	converted, err := convertVCardVersionContext(ctx, raw, version)
	switch {
	case err == nil:
		return converted, true, nil
	case errors.Is(err, errVCardConversionRefused):
		return "", false, nil
	default:
		return "", false, err
	}
}

// vcardDataForAccept negotiates the vCard version named by an Accept header,
// converting the stored copy when the client asked for the other advertised
// version. It reports whether the data it returns is a conversion rather than
// the stored octets, and errVCardConversionRefused when nothing the client
// accepts can be produced; it stops with ctx's error once ctx ends.
//
// A range that accepts text/vcard without naming a version, or names the
// stored one, is answered with the stored copy wherever it sits in the header;
// otherwise the first range naming a version the stored one converts to is.
//
// The Accept header is the client's to make as long as the server will read
// it, and a card can be megabytes, so the work is O(card) + O(header) however
// many ranges it holds: the stored VERSION is read once, a version the card
// has no conversion to is refused by name alone, and since 3.0 and 4.0 are the
// only pair that convert, at most one conversion is ever attempted.
func vcardDataForAccept(ctx context.Context, rawVCard, acceptHeader string) (string, bool, error) {
	acceptHeader = strings.TrimSpace(acceptHeader)
	if acceptHeader == "" {
		return rawVCard, false, nil
	}

	storedRead := false
	stored, convertible := "", false
	target := ""
	for rawRange := range strings.SplitSeq(acceptHeader, ",") {
		version, accepted := acceptedVCardVersion(rawRange)
		if !accepted {
			continue
		}
		if version == "" {
			return rawVCard, false, nil
		}
		if !storedRead {
			stored, convertible = acceptStoredVCardVersion(rawVCard)
			storedRead = true
		}
		if version == stored {
			return rawVCard, false, nil
		}
		if target == "" && convertible && vcardConversionPossible(stored, version) {
			target = version
		}
	}
	if target == "" {
		return "", false, errVCardConversionRefused
	}
	converted, err := convertVCardVersionFrom(ctx, rawVCard, stored, target)
	if err != nil {
		return "", false, err
	}
	return converted, true, nil
}

// acceptedVCardVersion reads one Accept range: whether it accepts text/vcard
// at a nonzero quality, and the vCard version it names, "" for none.
func acceptedVCardVersion(rawRange string) (string, bool) {
	parts := strings.Split(rawRange, ";")
	switch strings.ToLower(strings.TrimSpace(parts[0])) {
	case "*/*", "text/*", "text/vcard":
	default:
		return "", false
	}

	quality := 1.0
	version := ""
	for _, part := range parts[1:] {
		param := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(param) != 2 {
			continue
		}
		name := strings.TrimSpace(param[0])
		value := strings.TrimSpace(strings.Trim(strings.TrimSpace(param[1]), `"`))
		if strings.EqualFold(name, "q") {
			if parsed, err := strconv.ParseFloat(value, 64); err == nil {
				quality = parsed
			}
			continue
		}
		if strings.EqualFold(name, "version") && version == "" {
			version = value
		}
	}
	if quality <= 0 {
		return "", false
	}
	return version, true
}

// acceptStoredVCardVersion is the VERSION a stored card declares, and whether
// the card can be converted at all. A card whose VERSION the converter cannot
// read is never converted, but one that still declares a plain VERSION line is
// served to a client asking for that version.
func acceptStoredVCardVersion(rawVCard string) (string, bool) {
	if version, err := storedVCardVersion(rawVCard); err == nil {
		return version, true
	}
	version, _ := extractVCardVersion(rawVCard)
	return version, false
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
			return fmt.Errorf("unsupported filter")
		}
		if propFilter.TextMatch != nil {
			if _, ok := supportedCardDAVCollations[strings.ToLower(strings.TrimSpace(propFilter.TextMatch.Collation))]; !ok {
				return fmt.Errorf("unsupported collation")
			}
		}
		for _, paramFilter := range propFilter.ParamFilter {
			paramName := strings.ToUpper(strings.TrimSpace(paramFilter.Name))
			if _, ok := supportedCardDAVFilterParams[paramName]; !ok {
				return fmt.Errorf("unsupported filter")
			}
			if paramFilter.TextMatch == nil {
				continue
			}
			if _, ok := supportedCardDAVCollations[strings.ToLower(strings.TrimSpace(paramFilter.TextMatch.Collation))]; !ok {
				return fmt.Errorf("unsupported collation")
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

func filterVCardData(raw string, query *addressDataQuery) string {
	if query == nil || query.AllProp != nil || len(query.Prop) == 0 {
		return raw
	}

	type selEntry struct {
		name    string
		noValue string
	}
	entries := make([]selEntry, 0, len(query.Prop))
	for _, prop := range query.Prop {
		entries = append(entries, selEntry{
			name:    strings.ToUpper(strings.TrimSpace(prop.Name)),
			noValue: strings.ToLower(strings.TrimSpace(prop.NoValue)),
		})
	}

	out := make([]string, 0, 16)
	for _, text := range vcard.ContentLines(raw) {
		text = strings.TrimSpace(text)
		if isVCardEnvelope(text) {
			out = append(out, text)
			continue
		}
		line, ok := vcard.ParseLine(text)
		if !ok {
			continue
		}
		if line.Is("VERSION") { // any group or parameters: a card must keep its VERSION
			out = append(out, text)
			continue
		}
		name := vcardLineName(line)
		matched := false
		noValue := ""
		for _, entry := range entries {
			if vcardNameMatches(name, entry.name) {
				matched = true
				noValue = entry.noValue
				break
			}
		}
		if !matched {
			continue
		}
		if noValue == "yes" {
			out = append(out, text[:len(text)-len(line.Value)]) // head and ':' exactly as written
			continue
		}
		out = append(out, text)
	}
	if len(out) == 0 {
		return raw
	}
	return strings.Join(out, "\r\n") + "\r\n"
}

// collationFold applies the appropriate case folding for the given collation.
// For "i;ascii-casemap" it uses ASCII-only uppercasing per RFC 4790.
// For "i;unicode-casemap" (or empty/default) it uses Unicode case folding per RFC 5051.
func collationFold(s, collation string) string {
	switch strings.ToLower(strings.TrimSpace(collation)) {
	case "i;ascii-casemap":
		return asciiCasemapFold(s)
	default:
		return cases.Fold().String(s)
	}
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

func reportAddressData(report reportRequest) *addressDataQuery {
	if report.Prop != nil && report.Prop.AddressData != nil {
		return report.Prop.AddressData
	}
	return report.AddressData
}

func effectiveAddressDataRequest(req *reportProp, topLevelAddressData *addressDataQuery) *addressDataQuery {
	if req != nil && req.AddressData != nil {
		return req.AddressData
	}
	return topLevelAddressData
}

// buildAddressObjectReportResponse builds the DAV:response a CardDAV REPORT
// gives one contact. Conversion to a requested vCard version runs under ctx, so
// a report its client abandoned or its deadline stopped converts no further.
//
// A DAV:prop that names no CARDDAV:address-data, beside no top-level one, has
// the data filtered out by finishReportResponses, so the response is built
// without it: carrying it until then would keep every stored vCard the report
// reaches alive for the whole build, and charge the multistatus byte budget for
// octets the answer never carries. Without any DAV:prop the response goes out
// as built, data included.
func (h *DavServer) buildAddressObjectReportResponse(ctx context.Context, href string, contact store.Contact, req *reportProp, topLevelAddressData *addressDataQuery) (response, error) {
	addressDataReq := effectiveAddressDataRequest(req, topLevelAddressData)
	var rawData string
	if req == nil || addressDataReq != nil {
		data, ok, err := addressDataForQuery(ctx, contact.RawVCard, addressDataReq)
		if err != nil {
			return response{}, err
		}
		if !ok {
			return response{
				Href:   href,
				Status: httpStatusNotAcceptable,
				Error:  &responseError{SupportedAddressDataConversion: &struct{}{}},
			}, nil
		}
		rawData = filterVCardData(data, addressDataReq)
	}
	propertyStatus := etagProp(contact.ETag, rawData, false)
	if req != nil && req.SupportedReportSet != nil {
		propertyStatus.Prop.SupportedReportSet = addressbookSupportedReports()
	}
	return resourceResponse(href, propertyStatus), nil
}

func stripAddressBookAllprop(responses []response) {
	for i := range responses {
		for j := range responses[i].Propstat {
			prop := &responses[i].Propstat[j].Prop
			prop.AddressData = ""
			if prop.ResourceType == nil || prop.ResourceType.AddressBook == nil {
				continue
			}
			prop.AddressBookDesc = nil
			prop.SupportedAddressData = nil
			prop.AddressBookMaxResourceSize = ""
			prop.SupportedCollationSet = nil
		}
	}
}

func stripPrincipalAllprop(responses []response) {
	for i := range responses {
		for j := range responses[i].Propstat {
			prop := &responses[i].Propstat[j].Prop
			if prop.ResourceType == nil || prop.ResourceType.Principal == nil {
				continue
			}
			prop.CalendarHomeSet = nil
			prop.AddressbookHomeSet = nil
		}
	}
}

func writeCardDAVPrecondition(w http.ResponseWriter, status int, condition string) {
	writeConditionError(w, status, namespaceCardDAV, condition)
}

// writeCardDAVUIDConflict writes a no-uid-conflict error response including the
// href of the conflicting resource per RFC 6352 §6.3.2.1.
func writeCardDAVUIDConflict(w http.ResponseWriter, conflictHref string) {
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusConflict)
	var escaped strings.Builder
	if err := xml.EscapeText(&escaped, []byte(conflictHref)); err != nil {
		conflictHref = ""
	} else {
		conflictHref = escaped.String()
	}
	fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><C:no-uid-conflict><D:href>%s</D:href></C:no-uid-conflict></D:error>`, conflictHref)
}
