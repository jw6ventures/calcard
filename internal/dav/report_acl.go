package dav

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func isACLReport(name string) bool {
	switch name {
	case reportNameACLPrincipalPropSet, reportNamePrincipalMatch, reportNamePrincipalPropertySearch, reportNamePrincipalSearchPropertySet:
		return true
	default:
		return false
	}
}

func davReportName(local string) xml.Name {
	return xml.Name{Space: "DAV:", Local: local}
}

type aclReportPropertyName struct {
	XMLName xml.Name
}

type aclPrincipalPropSetRequest struct {
	XMLName xml.Name    `xml:"DAV: acl-principal-prop-set"`
	Prop    *reportProp `xml:"DAV: prop"`
}

type principalPropertyElement struct {
	Properties []aclReportPropertyName `xml:",any"`
}

func (p *principalPropertyElement) UnmarshalXML(decoder *xml.Decoder, start xml.StartElement) error {
	for {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if err := decodeEmptyXMLElement(decoder, token); err != nil {
				return err
			}
			p.Properties = append(p.Properties, aclReportPropertyName{XMLName: token.Name})
		case xml.CharData:
			if strings.TrimSpace(string(token)) != "" {
				return fmt.Errorf("unexpected text in %s", start.Name.Local)
			}
		case xml.EndElement:
			if token.Name == start.Name {
				return nil
			}
		}
	}
}

type principalMatchRequest struct {
	XMLName           xml.Name                  `xml:"DAV: principal-match"`
	PrincipalProperty *principalPropertyElement `xml:"DAV: principal-property"`
	Self              *struct{}                 `xml:"DAV: self"`
	Prop              *reportProp               `xml:"DAV: prop"`
}

type principalPropertySearchElement struct {
	Prop  principalPropertyElement `xml:"DAV: prop"`
	Match string                   `xml:"DAV: match"`
}

func (s *principalPropertySearchElement) UnmarshalXML(decoder *xml.Decoder, start xml.StartElement) error {
	if start.Name != davReportName("property-search") {
		return errors.New("invalid property-search element")
	}
	var children []xml.Name
	for {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if !modelledNamespace(token.Name.Space) {
				if err := decoder.Skip(); err != nil {
					return err
				}
				continue
			}
			children = append(children, token.Name)
			switch len(children) {
			case 1:
				if token.Name != davReportName("prop") {
					return errors.New("property-search must begin with prop")
				}
				if err := decoder.DecodeElement(&s.Prop, &token); err != nil {
					return err
				}
			case 2:
				if token.Name != davReportName("match") {
					return errors.New("property-search must end with match")
				}
				match, err := decodeStrictXMLText(decoder, token)
				if err != nil {
					return err
				}
				s.Match = match
			default:
				return errors.New("too many property-search children")
			}
		case xml.CharData:
			if strings.TrimSpace(string(token)) != "" {
				return errors.New("unexpected property-search text")
			}
		case xml.EndElement:
			if token.Name == start.Name {
				if len(children) != 2 || len(s.Prop.Properties) == 0 || strings.TrimSpace(s.Match) == "" {
					return errors.New("invalid property-search content")
				}
				return nil
			}
		}
	}
}

type principalPropertySearchRequest struct {
	XMLName                       xml.Name                         `xml:"DAV: principal-property-search"`
	Test                          string                           `xml:"test,attr"`
	Searches                      []principalPropertySearchElement `xml:"DAV: property-search"`
	Prop                          *reportProp                      `xml:"DAV: prop"`
	ApplyToPrincipalCollectionSet *struct{}                        `xml:"DAV: apply-to-principal-collection-set"`
}

// reportACL dispatches the four RFC 3744 principal reports. Each fixes its own
// traversal and is defined only for Depth 0, so any other Depth is a malformed
// request rather than a deeper traversal.
func (h *DavServer) reportACL(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, body []byte) {
	if depth := strings.TrimSpace(r.Header.Get("Depth")); depth != "" && depth != "0" {
		http.Error(w, "ACL reports require Depth: 0", http.StatusBadRequest)
		return
	}
	switch reportName, err := xmlRootName(body); {
	case err != nil:
		http.Error(w, "invalid ACL REPORT body", http.StatusBadRequest)
	case reportName == davReportName(reportNameACLPrincipalPropSet):
		h.reportACLPrincipalPropSet(w, r, user, cleanPath, body)
	case reportName == davReportName(reportNamePrincipalMatch):
		h.reportPrincipalMatch(w, r, user, cleanPath, body)
	case reportName == davReportName(reportNamePrincipalPropertySearch):
		h.reportPrincipalPropertySearch(w, r, user, cleanPath, body)
	case reportName == davReportName(reportNamePrincipalSearchPropertySet):
		h.reportPrincipalSearchPropertySet(w, r, cleanPath, body)
	default:
		http.Error(w, "unsupported ACL REPORT", http.StatusBadRequest)
	}
}

func (h *DavServer) reportACLPrincipalPropSet(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, body []byte) {
	children, err := directXMLChildNames(body)
	if err != nil || len(children) == 0 || countXMLName(children, davReportName("prop")) > 1 {
		http.Error(w, "invalid acl-principal-prop-set body", http.StatusBadRequest)
		return
	}
	var request aclPrincipalPropSetRequest
	if err := safeUnmarshalXML(body, &request); err != nil {
		http.Error(w, "invalid acl-principal-prop-set body", http.StatusBadRequest)
		return
	}
	expected, err := h.aclResourceExpectation(r.Context(), user, cleanPath, nil)
	if err != nil {
		writeResourceLookupFailure(w, err)
		return
	}
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		writeResourceLookupFailure(w, err)
		return
	}
	allowed, err := h.checkACLPrivilege(r.Context(), user, requestPathForCanonical(canonicalPath), "read-acl")
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	if !allowed {
		if readable, err := h.canReadACLTarget(r.Context(), user, cleanPath, expected); err != nil {
			writeServerFailure(w, err, "failed to evaluate ACL")
		} else if readable {
			writeNeedPrivileges(w, canonicalPath, "read-acl")
		} else {
			http.Error(w, "not found", http.StatusNotFound)
		}
		return
	}

	principalHrefs, err := h.aclPrincipalHrefs(r.Context(), user, canonicalPath)
	if err != nil {
		writeServerFailure(w, err, "failed to load principals")
		return
	}
	responses, err := h.aclPrincipalResponses(r.Context(), user, principalHrefs)
	if err != nil {
		writeServerFailure(w, err, "failed to load principal")
		return
	}
	if request.Prop == nil {
		for i := range responses {
			if responses[i].Status == "" {
				responses[i] = response{Href: responses[i].Href, Status: httpStatusOK}
			}
		}
	}
	responses, err = h.selectACLReportProperties(r, user, responses, request.Prop)
	if err != nil {
		writeServerFailure(w, err, "failed to build ACL principal response")
		return
	}
	h.writeReportMultiStatus(w, r, reportNameACLPrincipalPropSet, responses, "")
}

// aclPrincipalHrefs lists the principals the ACL of canonicalPath names: its
// owner, then those of its own entries, then those of the entries it inherits,
// each once.
func (h *DavServer) aclPrincipalHrefs(ctx context.Context, user *store.User, canonicalPath string) ([]string, error) {
	var principalHrefs []string
	owner, err := h.ownerPrincipalForPath(ctx, user, canonicalPath)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve resource owner: %w", err)
	}
	if owner != "" {
		principalHrefs = append(principalHrefs, owner)
	}
	if h.hasACLStore() {
		entries, err := h.aclEntriesForResource(ctx, canonicalPath)
		if err != nil {
			return nil, fmt.Errorf("failed to load ACL: %w", err)
		}
		principalHrefs = appendHTTPPrincipalHrefs(principalHrefs, entries)
		if inheritedPath := inheritedACLSourcePath(canonicalPath); inheritedPath != "" {
			inherited, err := h.aclEntriesForResource(ctx, inheritedPath)
			if err != nil {
				return nil, fmt.Errorf("failed to load inherited ACL: %w", err)
			}
			principalHrefs = appendHTTPPrincipalHrefs(principalHrefs, inherited)
		}
	}
	return uniqueNormalizedHrefs(principalHrefs), nil
}

func appendHTTPPrincipalHrefs(dst []string, entries []store.ACLEntry) []string {
	for _, entry := range entries {
		if isHTTPPrincipalHref(entry.PrincipalHref) {
			dst = append(dst, entry.PrincipalHref)
		}
	}
	return dst
}

// aclPrincipalResponses describes the principals at hrefs, which an ACL names,
// one response each. RFC 3744 section 9.2 has acl-principal-prop-set answer
// for every such principal, so one the requester may not read is answered as
// one that does not exist, with a 404 that neither drops it from the report
// nor discloses its properties. The principals' ACLs are read in one query and
// the readable users in another, however many there are.
func (h *DavServer) aclPrincipalResponses(ctx context.Context, current *store.User, hrefs []string) ([]response, error) {
	var ids []int64
	for _, href := range hrefs {
		if id, local := localPrincipalID(href); local {
			ids = append(ids, id)
		}
	}
	if err := h.prefetchPrincipalACLEntries(ctx, ids); err != nil {
		return nil, err
	}
	var readable []int64
	for _, id := range ids {
		allowed, err := h.checkACLPrivilege(ctx, current, aclutil.PrincipalHref(id), "read")
		if err != nil {
			return nil, err
		}
		if allowed && id != current.ID {
			readable = append(readable, id)
		}
	}
	principals, err := h.usersByID(ctx, readable)
	if err != nil {
		return nil, err
	}

	responses := make([]response, 0, len(hrefs))
	for _, href := range hrefs {
		id, local := localPrincipalID(href)
		if !local {
			responses = append(responses, response{Href: href, Status: httpStatusNotFound})
			continue
		}
		principal, found := principals[id]
		if id == current.ID {
			principal, found = *current, true
		}
		if !found {
			responses = append(responses, response{Href: ensureCollectionHref(href), Status: httpStatusNotFound})
			continue
		}
		responses = append(responses, principalResponse(ensureCollectionHref(href), &principal, current))
	}
	return responses, nil
}

func (h *DavServer) reportPrincipalMatch(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, body []byte) {
	children, err := directXMLChildNames(body)
	if err != nil || !validPrincipalMatchChildren(children) {
		http.Error(w, "invalid principal-match body", http.StatusBadRequest)
		return
	}
	var request principalMatchRequest
	if err := safeUnmarshalXML(body, &request); err != nil || (request.Self == nil) == (request.PrincipalProperty == nil) {
		http.Error(w, "invalid principal-match body", http.StatusBadRequest)
		return
	}
	if request.PrincipalProperty != nil && len(request.PrincipalProperty.Properties) != 1 {
		http.Error(w, "principal-property must name exactly one property", http.StatusBadRequest)
		return
	}
	// The member data DAV:prop names is negotiated as the calendaring and
	// address book reports negotiate it: RFC 4791 §9.6 and §1.3 refuse an
	// unsupported calendar-data media type with a 403, RFC 6352 §8.6 an
	// unsupported address-data one with a 415.
	if request.Prop != nil {
		if !supportedCalendarDataRequest(request.Prop.CalendarData) {
			writeCalDAVError(w, http.StatusForbidden, conditionSupportedCalendarData)
			return
		}
		if err := validateAddressDataRequest(request.Prop.AddressData); err != nil {
			writeCardDAVPrecondition(w, http.StatusUnsupportedMediaType, conditionSupportedAddressData)
			return
		}
	}
	// principal-match is a collection report (RFC 3744 §9.3); RFC 3253 §3.6
	// refuses a report a resource does not support with DAV:supported-report.
	if !h.isDAVCollection(r.Context(), user, cleanPath) {
		writeDAVError(w, http.StatusForbidden, conditionSupportedReport)
		return
	}
	responses, err := h.principalMatchResponses(r, user, cleanPath, request)
	if err != nil {
		if h.answerInterruptedReport(w, r, reportNamePrincipalMatch, err) {
			return
		}
		switch {
		case errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden):
			http.Error(w, "not found", http.StatusNotFound)
		case errors.Is(err, errTooManyCandidateRows) || errors.Is(err, errMultistatusTooLarge):
			writeInsufficientStorage(w)
		default:
			writeServerFailure(w, err, "failed to build principal-match response")
		}
		return
	}
	h.writeReportMultiStatus(w, r, reportNamePrincipalMatch, responses, "")
}

// principalMatchResponses answers principal-match (RFC 3744 §9.3) over the
// members of cleanPath at any depth. The members are walked as metadata
// (walkPropfindCandidates) and matched a batch at a time, reading for each
// only what the match compares: nothing for DAV:self and DAV:principal-URL,
// which the resource type and href decide, the owner for DAV:owner, and for a
// dead property its value alone, capped at the multistatus ceiling in stored
// octets across the report. Only a match is built into an answer, with only
// the properties the request names -- the stored bodies of the matched
// members alone where it names calendar-data or address-data, the calendar
// data projected by its RFC 4791 §9.6 selection one member at a time against
// what the answer's byte budget has left -- and charged to the multistatus
// byte budget as it is, so the report holds one batch of candidates and the
// answer, which stops at the ceiling with errMultistatusTooLarge.
func (h *DavServer) principalMatchResponses(r *http.Request, user *store.User, cleanPath string, request principalMatchRequest) ([]response, error) {
	requestHref := ensureCollectionHref(cleanDAVPath(cleanPath))
	currentPrincipal := ensureCollectionHref(aclutil.PrincipalHref(user.ID))
	var property xml.Name
	sourceMask := propDecorationMask{}
	if request.PrincipalProperty != nil {
		property = request.PrincipalProperty.Properties[0].XMLName
		if property != davReportName("owner") && property != davReportName("principal-URL") {
			sourceMask = propDecorationMask{
				deadProperties: true,
				deadNames:      []store.QName{{NamespaceURI: property.Space, LocalName: property.Local}},
				deadSelected:   true,
				deadSources:    h.newMultistatusByteBudget(),
			}
		}
	}
	m := &principalMatcher{
		h:                h,
		r:                r,
		user:             user,
		request:          request,
		property:         property,
		requestHref:      requestHref,
		currentPrincipal: currentPrincipal,
		sourceMask:       sourceMask,
		budget:           h.newMultistatusByteBudget(),
	}
	var projection calendarDataProjection
	if request.Prop != nil {
		m.selection = &propfindRequest{Prop: &propfindPropQuery{propertySelection: request.Prop.propertySelection, AddressData: request.Prop.AddressData}}
		if request.Prop.CalendarData != nil {
			m.selection.Prop.CalendarData = &struct{}{}
			// principal-match carries no CALDAV:timezone; each calendar's
			// own zone is applied as its members are built.
			projection = newCalendarDataProjection(request.Prop.CalendarData, floatingZone{}).withPool(reportProjectionWork(r.Context()))
		}
		m.mask = decorationMaskFor(m.selection)
		m.mask.budget = m.budget
	}
	m.responses = []response{}
	if err := h.walkPropfindCandidates(r.Context(), cleanPath, depthInfinity, user, m.selection, projection, m.budget, m.batch); err != nil {
		return nil, err
	}
	return m.responses, nil
}

// principalMatcher holds what a principal-match REPORT compares and builds
// each batch of candidates with.
type principalMatcher struct {
	h                *DavServer
	r                *http.Request
	user             *store.User
	request          principalMatchRequest
	property         xml.Name
	requestHref      string
	currentPrincipal string
	selection        *propfindRequest
	mask, sourceMask propDecorationMask
	budget           *multistatusByteBudget
	// responses is the answer, finished and charged to budget.
	responses []response
}

// batch finishes the matches among batch into the answer, the members among
// them read with the bodies the selection sends.
func (m *principalMatcher) batch(ctx context.Context, batch []response, bodies candidateBodies) error {
	// RFC 3744 §9.3 reports the members of the Request-URI, not the
	// Request-URI itself, so it is dropped before anything is read for
	// it: a property it stores is never compared, nor charged.
	candidates := make([]response, 0, len(batch))
	positions := make([]int, 0, len(batch))
	for i, candidate := range batch {
		if href := ensureCollectionHref(normalizeDAVHref(candidate.Href)); href != m.requestHref && len(candidate.Propstat) != 0 {
			candidates = append(candidates, candidate)
			positions = append(positions, i)
		}
	}
	var dead map[string][]store.DeadProperty
	if m.sourceMask.deadProperties && len(candidates) > 0 {
		var err error
		dead, err = m.h.deadPropertiesForResponses(ctx, m.user, candidates, m.sourceMask)
		if err != nil {
			return err
		}
	}
	var kept []int
	for i, candidate := range candidates {
		var principalHrefs []string
		if m.request.Self != nil {
			if propfindKindOf(candidate) == kindPrincipal {
				principalHrefs = []string{candidate.Href}
			}
		} else {
			var err error
			principalHrefs, err = m.h.principalPropertyHrefs(ctx, m.user, candidate, m.property, dead)
			if err != nil {
				return err
			}
		}
		if slices.ContainsFunc(principalHrefs, func(href string) bool {
			return ensureCollectionHref(normalizeDAVHref(href)) == m.currentPrincipal
		}) {
			kept = append(kept, positions[i])
		}
	}
	return bodies(ctx, kept, m.finish)
}

// finish builds a run of matches with the properties the request names, or
// as their hrefs alone where it names none, and charges them to the budget
// before adding them to the answer.
func (m *principalMatcher) finish(ctx context.Context, matches []response) error {
	if m.selection != nil {
		if err := m.h.decorateAndFilter(ctx, m.r, m.user, matches, m.selection, m.mask); err != nil {
			return err
		}
	} else {
		for i := range matches {
			matches[i] = response{Href: matches[i].Href, Status: httpStatusOK}
		}
	}
	if err := m.budget.keep(matches, m.budget.mark()); err != nil {
		return err
	}
	m.responses = append(m.responses, matches...)
	return nil
}

// principalPropertyHrefs returns the hrefs the candidate's property holds,
// which principal-match compares with the requester's principal: DAV:owner,
// DAV:principal-URL on a principal, or the DAV:href children of a dead
// property (RFC 3744 §9.3 names any property whose value is a principal href),
// read from dead, keyed by canonical resource path.
func (h *DavServer) principalPropertyHrefs(ctx context.Context, user *store.User, candidate response, property xml.Name, dead map[string][]store.DeadProperty) ([]string, error) {
	switch property {
	case davReportName("owner"):
		owner, err := h.ownerPrincipalForPath(ctx, user, normalizeDAVHref(candidate.Href))
		return []string{owner}, err
	case davReportName("principal-URL"):
		if propfindKindOf(candidate) == kindPrincipal {
			return []string{candidate.Href}, nil
		}
		return nil, nil
	}
	if len(dead) == 0 {
		return nil, nil
	}
	resourcePath := normalizeDAVHref(candidate.Href)
	if canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath); err == nil && canonicalPath != "" {
		resourcePath = canonicalPath
	}
	for _, stored := range dead[resourcePath] {
		if stored.NamespaceURI == property.Space && stored.LocalName == property.Local {
			return xmlPropertyHrefs(XMLProperty{Name: property, Value: rawXMLValue(stored.InnerXML)})
		}
	}
	return nil, nil
}

// xmlPropertyHrefs returns the DAV:href elements a property value holds at
// any depth.
func xmlPropertyHrefs(property XMLProperty) ([]string, error) {
	encoded, err := marshalXMLPropertyForExpansion(property)
	if err != nil {
		return nil, err
	}
	decoder := xml.NewDecoder(bytes.NewReader(encoded))
	var hrefs []string
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return hrefs, nil
		}
		if err != nil {
			return nil, err
		}
		start, ok := token.(xml.StartElement)
		if !ok || start.Name != davQName("href") {
			continue
		}
		var href string
		if err := decoder.DecodeElement(&href, &start); err != nil {
			return nil, err
		}
		hrefs = append(hrefs, strings.TrimSpace(href))
	}
}

func (h *DavServer) reportPrincipalPropertySearch(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, body []byte) {
	children, err := directXMLChildNames(body)
	if err != nil || !validPrincipalPropertySearchChildren(children) {
		http.Error(w, "invalid principal-property-search body", http.StatusBadRequest)
		return
	}
	var request principalPropertySearchRequest
	if err := safeUnmarshalXML(body, &request); err != nil || len(request.Searches) == 0 {
		http.Error(w, "invalid principal-property-search body", http.StatusBadRequest)
		return
	}
	if request.Test != "" && request.Test != "allof" && request.Test != "anyof" {
		http.Error(w, "invalid principal-property-search test", http.StatusBadRequest)
		return
	}
	// The target is resolved as a Depth: 0 PROPFIND would, without decorating
	// it: the search answers from the principals alone.
	targetFound := false
	err = h.walkPropfindCandidates(r.Context(), cleanPath, "0", user, nil, calendarDataProjection{}, nil, func(_ context.Context, batch []response, _ candidateBodies) error {
		targetFound = targetFound || len(batch) > 0
		return nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, errForbidden) {
		writeServerFailure(w, err, "failed to resolve report target")
		return
	}
	if err != nil || !targetFound {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	// RFC 3744 §9.4 runs the search over the members, at any depth, of the
	// collection the report is applied to, and DAV:apply-to-principal-collection-set
	// redirects it to the principal collections. CalCard's principals are the
	// members of its one principal collection, which is itself a member of the
	// DAV root; every other Request-URI has no principal among its members.
	responses := []response{}
	if request.ApplyToPrincipalCollectionSet != nil || holdsPrincipalMembers(cleanPath) {
		responses, err = h.searchPrincipals(r.Context(), user, request)
		if err != nil {
			writeServerFailure(w, err, "failed to search principals")
			return
		}
	}
	responses, err = h.selectACLReportProperties(r, user, responses, request.Prop)
	if err != nil {
		writeServerFailure(w, err, "failed to build principal search response")
		return
	}
	h.writeReportMultiStatus(w, r, reportNamePrincipalPropertySearch, responses, "")
}

func holdsPrincipalMembers(cleanPath string) bool {
	switch cleanDAVPath(cleanPath) {
	case davRootPath, principalPrefix:
		return true
	default:
		return false
	}
}

// searchPrincipals answers the search over every principal the requester may
// read. Limiting it so keeps the report from enumerating the names and
// addresses of other users on a shared server; RFC 3744 §9.4 reports only what
// the requester may read.
func (h *DavServer) searchPrincipals(ctx context.Context, user *store.User, request principalPropertySearchRequest) ([]response, error) {
	if h.store == nil || h.store.Users == nil {
		return nil, errors.New("principal repository unavailable")
	}
	principals, err := h.principalSearchCandidates(ctx, request.Searches)
	if err != nil {
		return nil, err
	}
	matches := slices.DeleteFunc(principals, func(principal store.User) bool {
		return !principalMatchesSearches(&principal, request.Searches, request.Test == "anyof")
	})
	matchIDs := make([]int64, len(matches))
	for i := range matches {
		matchIDs[i] = matches[i].ID
	}
	if err := h.prefetchPrincipalACLEntries(ctx, matchIDs); err != nil {
		return nil, err
	}
	responses := make([]response, 0, len(matches))
	for i := range matches {
		principal := &matches[i]
		href := aclutil.PrincipalHref(principal.ID)
		allowed, err := h.checkACLPrivilege(ctx, user, href, "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			continue
		}
		if request.Prop == nil {
			responses = append(responses, response{Href: href, Status: httpStatusOK})
		} else {
			responses = append(responses, principalResponse(href, principal, user))
		}
	}
	return responses, nil
}

// principalSearchCandidates lists, in ListActive's order, principals holding
// every one the searches match: those holding the text of a search in the
// field principalSearchTerms names for it, or, where it cannot name the
// text, every active principal. principalMatchesSearches decides each.
func (h *DavServer) principalSearchCandidates(ctx context.Context, searches []principalPropertySearchElement) ([]store.User, error) {
	if terms, ok := principalSearchTerms(searches); ok {
		return h.store.Users.ListActiveContaining(ctx, terms)
	}
	return h.store.Users.ListActive(ctx)
}

// principalSearchTerms names, for each search, its text in the field of its
// first property, lowered as principalMatchesSearch lowers it. A search
// matches only a principal each property of which holds its text, and none
// at all when one of them is not searched, so whether the searches are ANDed
// or ORed, a principal they match holds the text of one of them in that
// field. The display name is the full name, the email or "Principal <id>"
// (principalDisplayName), trimmed, and so a run of the characters of a text
// ActiveUserSearch.DisplayName names, which strings.ToLower lowers one
// character at a time. ok is false when such a text lowers to non-ASCII,
// which the store cannot look for as strings.ToLower lowers it.
func principalSearchTerms(searches []principalPropertySearchElement) (terms store.ActiveUserSearch, ok bool) {
	for _, search := range searches {
		if len(search.Prop.Properties) == 0 {
			continue
		}
		var field *[]string
		switch search.Prop.Properties[0].XMLName {
		case principalSearchProperties[0].name:
			field = &terms.DisplayName
		case principalSearchProperties[1].name:
			field = &terms.Email
		case principalSearchProperties[2].name:
			field = &terms.MailtoEmail
		default:
			continue
		}
		text := strings.ToLower(search.Match)
		if strings.IndexFunc(text, func(r rune) bool { return r >= utf8.RuneSelf }) >= 0 {
			return store.ActiveUserSearch{}, false
		}
		*field = append(*field, text)
	}
	return terms, true
}

// prefetchPrincipalACLEntries reads, in one query, the ACL of each of the
// principals ids into the request's ACL cache, from which checkACLPrivilege
// then decides read on each. That ACL is all the decision reads: a principal
// resource is canonical as it is named, and is a member of no collection
// whose ACL it inherits (aclDecisionPaths). The decision does not read the
// requester's own, which it owns, but decorating its answer with DAV:acl or
// DAV:current-user-privilege-set does, so it is read along with the rest.
func (h *DavServer) prefetchPrincipalACLEntries(ctx context.Context, ids []int64) error {
	paths := make([]string, len(ids))
	for i, id := range ids {
		paths[i] = cleanDAVPath(aclutil.PrincipalHref(id))
	}
	return h.cacheACLEntries(ctx, paths)
}

// principalMatchesSearches applies the RFC 3744 §9.4 conjunction: a principal
// matches only if every DAV:property-search matches it, and a property-search
// only if every property it names does. anyof, the calendarserver extension's
// test="anyof" that Apple's directory search sends, makes one matching
// property-search enough. A property the server does not search matches
// nothing (§9.4).
func principalMatchesSearches(principal *store.User, searches []principalPropertySearchElement, anyof bool) bool {
	for _, search := range searches {
		matched := principalMatchesSearch(principal, search)
		if matched == anyof {
			return anyof
		}
	}
	return !anyof
}

func principalMatchesSearch(principal *store.User, search principalPropertySearchElement) bool {
	if len(search.Prop.Properties) == 0 {
		return false
	}
	needle := strings.ToLower(search.Match)
	for _, property := range search.Prop.Properties {
		value, searchable := searchablePrincipalValue(principal, property.XMLName)
		if !searchable || !strings.Contains(strings.ToLower(value), needle) {
			return false
		}
	}
	return true
}

// principalSearchProperties are the properties principal-property-search
// searches, in the order principal-search-property-set lists them.
var principalSearchProperties = []struct {
	name        xml.Name
	description string
}{
	{davReportName("displayname"), "Display name"},
	{xml.Name{Space: "http://calendarserver.org/ns/", Local: "email-address-set"}, "Email addresses"},
	{xml.Name{Space: "urn:ietf:params:xml:ns:caldav", Local: "calendar-user-address-set"}, "Calendar user addresses"},
}

// searchablePrincipalValue is the text a search over name compares against,
// and whether name is searchable at all.
func searchablePrincipalValue(principal *store.User, name xml.Name) (string, bool) {
	switch name {
	case principalSearchProperties[0].name:
		return principalDisplayName(principal), true
	case principalSearchProperties[1].name:
		return principal.PrimaryEmail, principal.PrimaryEmail != ""
	case principalSearchProperties[2].name:
		return "mailto:" + principal.PrimaryEmail, principal.PrimaryEmail != ""
	default:
		return "", false
	}
}

// reportPrincipalSearchPropertySet answers with the properties
// principal-property-search will actually search, which RFC 3744 §9.5 requires
// to be exactly the set that report honours. The request body is defined as an
// empty element, so any content makes it malformed.
func (h *DavServer) reportPrincipalSearchPropertySet(w http.ResponseWriter, r *http.Request, cleanPath string, body []byte) {
	// RFC 3744 §9.5 defines the report on the principal collection, and RFC
	// 3253 §3.6 refuses it elsewhere as a report the resource does not support.
	if cleanDAVPath(cleanPath) != principalPrefix {
		writeDAVError(w, http.StatusForbidden, conditionSupportedReport)
		return
	}
	children, err := directXMLChildNames(body)
	if err != nil || len(modelledChildren(children)) != 0 {
		http.Error(w, "invalid principal-search-property-set request", http.StatusBadRequest)
		return
	}
	var out strings.Builder
	out.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:principal-search-property-set xmlns:D="DAV:">`)
	for _, property := range principalSearchProperties {
		fmt.Fprintf(&out, `<D:principal-search-property><D:prop><P:%s xmlns:P="%s"/></D:prop><D:description xml:lang="en">%s</D:description></D:principal-search-property>`,
			property.name.Local, property.name.Space, property.description)
	}
	out.WriteString(`</D:principal-search-property-set>`)
	if !h.requireRequestPreconditions(w, r) {
		return
	}
	writeXML(w, http.StatusOK, out.String())
}

func (h *DavServer) selectACLReportProperties(r *http.Request, user *store.User, responses []response, requested *reportProp) ([]response, error) {
	if requested == nil {
		return responses, nil
	}
	selection := &propfindRequest{Prop: &propfindPropQuery{propertySelection: requested.propertySelection}}
	if err := h.decorateAndFilter(r.Context(), r, user, responses, selection, decorationMaskFor(selection)); err != nil {
		return nil, err
	}
	return responses, nil
}

// decorateAndFilter decorates responses with mask and narrows each to the
// properties selection names.
func (h *DavServer) decorateAndFilter(ctx context.Context, r *http.Request, user *store.User, responses []response, selection *propfindRequest, mask propDecorationMask) error {
	if err := h.decoratePropfindResponses(ctx, r, user, responses, mask); err != nil {
		return err
	}
	for i := range responses {
		filtered, err := filterPropfindResponse(ctx, responses[i], selection)
		if err != nil {
			return err
		}
		responses[i] = filtered
	}
	return nil
}

func (h *DavServer) isDAVCollection(ctx context.Context, user *store.User, cleanPath string) bool {
	cleanPath = cleanDAVPath(cleanPath)
	if isDAVRootPath(cleanPath) {
		return true
	}
	target := parsedDAVTarget(ctx, cleanPath)
	if target.Valid && !target.Resource && target.CollectionSegment != "" {
		return true
	}
	_, ok := h.davRegistry().registeredExtensionCollection(cleanPath)
	return ok
}

// modelledChildren drops the children of a namespace the report grammars do
// not model, which RFC 3744 section 10 and RFC 4918 section 17 have the
// server ignore.
func modelledChildren(children []xml.Name) []xml.Name {
	return slices.DeleteFunc(children, func(name xml.Name) bool { return !modelledNamespace(name.Space) })
}

func validPrincipalMatchChildren(children []xml.Name) bool {
	children = modelledChildren(children)
	if len(children) < 1 || len(children) > 2 || children[0] != davReportName("self") && children[0] != davReportName("principal-property") {
		return false
	}
	return len(children) == 1 || children[1] == davReportName("prop")
}

func validPrincipalPropertySearchChildren(children []xml.Name) bool {
	children = modelledChildren(children)
	index := 0
	for index < len(children) && children[index] == davReportName("property-search") {
		index++
	}
	if index == 0 {
		return false
	}
	if index < len(children) && children[index] == davReportName("prop") {
		index++
	}
	if index < len(children) && children[index] == davReportName("apply-to-principal-collection-set") {
		index++
	}
	return index == len(children)
}

func isHTTPPrincipalHref(href string) bool {
	normalized := strings.TrimSpace(href)
	if strings.HasPrefix(normalized, "/") {
		return true
	}
	parsed, err := url.Parse(normalized)
	return err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Host != ""
}

func uniqueNormalizedHrefs(hrefs []string) []string {
	seen := make(map[string]struct{}, len(hrefs))
	result := make([]string, 0, len(hrefs))
	for _, href := range hrefs {
		normalized := ensureCollectionHref(normalizeDAVHref(href))
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		result = append(result, href)
	}
	return result
}

func localPrincipalID(href string) (int64, bool) {
	parsed, err := url.Parse(strings.TrimSpace(href))
	if err != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return 0, false
	}
	return parsePrincipalPath(path.Clean(parsed.Path))
}
