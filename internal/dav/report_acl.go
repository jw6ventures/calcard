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
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

func isACLReport(name string) bool {
	switch name {
	case "acl-principal-prop-set", "principal-match", "principal-property-search", "principal-search-property-set":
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

func decodeEmptyXMLElement(decoder *xml.Decoder, start xml.StartElement) error {
	for {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			return fmt.Errorf("nested element in %s", start.Name.Local)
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
		return fmt.Errorf("invalid property-search element")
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
					return fmt.Errorf("property-search must begin with prop")
				}
				if err := decoder.DecodeElement(&s.Prop, &token); err != nil {
					return err
				}
			case 2:
				if token.Name != davReportName("match") {
					return fmt.Errorf("property-search must end with match")
				}
				match, err := decodeStrictXMLText(decoder, token)
				if err != nil {
					return err
				}
				s.Match = match
			default:
				return fmt.Errorf("too many property-search children")
			}
		case xml.CharData:
			if strings.TrimSpace(string(token)) != "" {
				return fmt.Errorf("unexpected property-search text")
			}
		case xml.EndElement:
			if token.Name == start.Name {
				if len(children) != 2 || len(s.Prop.Properties) == 0 || strings.TrimSpace(s.Match) == "" {
					return fmt.Errorf("invalid property-search content")
				}
				return nil
			}
		}
	}
}

func decodeStrictXMLText(decoder *xml.Decoder, start xml.StartElement) (string, error) {
	var value strings.Builder
	for {
		token, err := decoder.Token()
		if err != nil {
			return "", err
		}
		switch token := token.(type) {
		case xml.CharData:
			value.Write(token)
		case xml.StartElement:
			return "", fmt.Errorf("nested element in %s", start.Name.Local)
		case xml.EndElement:
			if token.Name == start.Name {
				return value.String(), nil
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
	case reportName == davReportName("acl-principal-prop-set"):
		h.reportACLPrincipalPropSet(w, r, user, cleanPath, body)
	case reportName == davReportName("principal-match"):
		h.reportPrincipalMatch(w, r, user, cleanPath, body)
	case reportName == davReportName("principal-property-search"):
		h.reportPrincipalPropertySearch(w, r, user, cleanPath, body)
	case reportName == davReportName("principal-search-property-set"):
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
	expected, err := h.aclResourceExpectation(r.Context(), user, cleanPath)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
		} else {
			writeServerFailure(w, err, "failed to resolve resource")
		}
		return
	}
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
		} else {
			writeServerFailure(w, err, "failed to resolve resource")
		}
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

	var principalHrefs []string
	owner, err := h.ownerPrincipalForPath(r.Context(), user, canonicalPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource owner")
		return
	}
	if owner != "" {
		principalHrefs = append(principalHrefs, owner)
	}
	if h != nil && h.store != nil && h.store.ACLEntries != nil {
		entries, err := h.aclEntriesForResource(r.Context(), canonicalPath)
		if err != nil {
			writeServerFailure(w, err, "failed to load ACL")
			return
		}
		for _, entry := range entries {
			if isHTTPPrincipalHref(entry.PrincipalHref) {
				principalHrefs = append(principalHrefs, entry.PrincipalHref)
			}
		}
		if inheritedPath := inheritedACLSourcePath(canonicalPath); inheritedPath != "" {
			inherited, err := h.aclEntriesForResource(r.Context(), inheritedPath)
			if err != nil {
				writeServerFailure(w, err, "failed to load inherited ACL")
				return
			}
			for _, entry := range inherited {
				if isHTTPPrincipalHref(entry.PrincipalHref) {
					principalHrefs = append(principalHrefs, entry.PrincipalHref)
				}
			}
		}
	}
	principalHrefs = uniqueNormalizedHrefs(principalHrefs)
	responses := make([]response, 0, len(principalHrefs))
	for _, href := range principalHrefs {
		principalResponse, err := h.aclPrincipalResponse(r.Context(), user, href)
		if err != nil {
			writeServerFailure(w, err, "failed to load principal")
			return
		}
		if request.Prop == nil && principalResponse.Status == "" {
			principalResponse = response{Href: principalResponse.Href, Status: httpStatusOK}
		}
		responses = append(responses, principalResponse)
	}
	responses, err = h.selectACLReportProperties(r, user, responses, request.Prop)
	if err != nil {
		writeServerFailure(w, err, "failed to build ACL principal response")
		return
	}
	h.writeReportMultiStatus(w, r, "acl-principal-prop-set", responses, "")
}

// aclPrincipalResponse describes one principal an ACL names. RFC 3744 section
// 9.2 has acl-principal-prop-set answer for every such principal, so one the
// requester may not read is answered as one that does not exist, with a 404
// that neither drops it from the report nor discloses its properties.
func (h *DavServer) aclPrincipalResponse(ctx context.Context, current *store.User, href string) (response, error) {
	id, local := localPrincipalID(href)
	if !local {
		return response{Href: href, Status: httpStatusNotFound}, nil
	}
	readable, err := h.checkACLPrivilege(ctx, current, href, "read")
	if err != nil {
		return response{}, err
	}
	if !readable {
		return response{Href: ensureCollectionHref(href), Status: httpStatusNotFound}, nil
	}
	var principal *store.User
	if current != nil && current.ID == id {
		copy := *current
		principal = &copy
	} else if h != nil && h.store != nil && h.store.Users != nil {
		var err error
		principal, err = h.store.Users.GetByID(ctx, id)
		if err != nil {
			return response{}, err
		}
	}
	if principal == nil {
		return response{Href: ensureCollectionHref(href), Status: httpStatusNotFound}, nil
	}
	return principalResponse(ensureCollectionHref(href), principal), nil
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
	// principal-match is a collection report (RFC 3744 §9.3); RFC 3253 §3.6
	// refuses a report a resource does not support with DAV:supported-report.
	if !h.isDAVCollection(r.Context(), user, cleanPath) {
		writeDAVError(w, http.StatusForbidden, "supported-report")
		return
	}
	responses, err := h.principalMatchResponses(r, user, cleanPath, request)
	if err != nil {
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
	h.writeReportMultiStatus(w, r, "principal-match", responses, "")
}

// principalMatchResponses answers principal-match (RFC 3744 §9.3) over the
// members of cleanPath at any depth. The members are walked as metadata
// (walkPropfindCandidates) and matched a batch at a time, reading for each
// only what the match compares: nothing for DAV:self and DAV:principal-URL,
// which the resource type and href decide, the owner for DAV:owner, and for a
// dead property its value alone, capped at the multistatus ceiling in stored
// octets across the report. Only a match is built into an answer, with only
// the properties the request names, and charged to the multistatus byte
// budget as it is, so the report holds one batch of candidates and the
// answer, which stops at the ceiling with errMultistatusTooLarge.
func (h *DavServer) principalMatchResponses(r *http.Request, user *store.User, cleanPath string, request principalMatchRequest) ([]response, error) {
	requestHref := ensureCollectionHref(cleanDAVPath(cleanPath))
	currentPrincipal := ensureCollectionHref(h.principalURL(user))
	var property xml.Name
	sourceMask := propDecorationMask{}
	if request.PrincipalProperty != nil {
		property = request.PrincipalProperty.Properties[0].XMLName
		if property != davReportName("owner") && property != davReportName("principal-URL") {
			_, maxBytes := h.multistatusLimits()
			if maxBytes <= 0 {
				maxBytes = defaultMaxMultistatusBytes
			}
			sourceMask = propDecorationMask{
				deadProperties: true,
				deadNames:      []store.QName{{NamespaceURI: property.Space, LocalName: property.Local}},
				deadSelected:   true,
				deadSources:    &multistatusByteBudget{remaining: maxBytes},
			}
		}
	}
	budget := h.newMultistatusByteBudget()
	var selection *propfindRequest
	mask := propDecorationMask{}
	if request.Prop != nil {
		selection = &propfindRequest{Prop: &propfindPropQuery{propertySelection: request.Prop.propertySelection}}
		mask = decorationMaskFor(selection)
		mask.deadBudget = budget
	}
	responses := []response{}
	err := h.walkPropfindCandidates(r.Context(), cleanPath, "infinity", user, func(ctx context.Context, batch []response) error {
		// RFC 3744 §9.3 reports the members of the Request-URI, not the
		// Request-URI itself, so it is dropped before anything is read for
		// it: a property it stores is never compared, nor charged.
		candidates := make([]response, 0, len(batch))
		for _, candidate := range batch {
			if href := ensureCollectionHref(normalizeDAVHref(candidate.Href)); href != requestHref && len(candidate.Propstat) != 0 {
				candidates = append(candidates, candidate)
			}
		}
		var dead map[string][]store.DeadProperty
		if sourceMask.deadProperties && len(candidates) > 0 {
			var err error
			dead, err = h.deadPropertiesForResponses(ctx, user, candidates, sourceMask)
			if err != nil {
				return err
			}
		}
		var matches []response
		for _, candidate := range candidates {
			var principalHrefs []string
			if request.Self != nil {
				if propfindKindOf(candidate) == kindPrincipal {
					principalHrefs = []string{candidate.Href}
				}
			} else {
				var err error
				principalHrefs, err = h.principalPropertyHrefs(ctx, user, candidate, property, dead)
				if err != nil {
					return err
				}
			}
			matched := false
			for _, principalHref := range principalHrefs {
				matched = matched || ensureCollectionHref(normalizeDAVHref(principalHref)) == currentPrincipal
			}
			if !matched {
				continue
			}
			if selection == nil {
				matches = append(matches, response{Href: candidate.Href, Status: httpStatusOK})
			} else {
				matches = append(matches, candidate)
			}
		}
		if len(matches) == 0 {
			return nil
		}
		if selection != nil {
			if err := h.decoratePropfindResponses(ctx, r, user, matches, mask); err != nil {
				return err
			}
			for i := range matches {
				filtered, err := filterPropfindResponse(ctx, matches[i], selection)
				if err != nil {
					return err
				}
				matches[i] = filtered
			}
		}
		if err := budget.keep(matches, budget.mark()); err != nil {
			return err
		}
		responses = append(responses, matches...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return responses, nil
}

// principalPropertyHrefs returns the hrefs the candidate's property holds,
// which principal-match compares with the requester's principal: DAV:owner,
// DAV:principal-URL on a principal, or the DAV:href children of a dead
// property (RFC 3744 §9.3 names any property whose value is a principal href),
// read from dead, keyed by canonical resource path.
func (h *DavServer) principalPropertyHrefs(ctx context.Context, user *store.User, candidate response, property xml.Name, dead map[string][]store.DeadProperty) ([]string, error) {
	switch property {
	case davReportName("owner"):
		owner, err := h.ownerPrincipalForPath(ctx, user, candidate.Href)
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
	err = h.walkPropfindCandidates(r.Context(), cleanPath, "0", user, func(_ context.Context, batch []response) error {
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
	h.writeReportMultiStatus(w, r, "principal-property-search", responses, "")
}

func holdsPrincipalMembers(cleanPath string) bool {
	switch cleanDAVPath(cleanPath) {
	case "/dav", "/dav/principals":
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
	if h == nil || h.store == nil || h.store.Users == nil {
		return nil, errors.New("principal repository unavailable")
	}
	principals, err := h.store.Users.ListActive(ctx)
	if err != nil {
		return nil, err
	}
	responses := make([]response, 0, len(principals))
	for i := range principals {
		principal := &principals[i]
		if !principalMatchesSearches(principal, request.Searches, request.Test == "anyof") {
			continue
		}
		href := h.principalURL(principal)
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
			responses = append(responses, principalResponse(href, principal))
		}
	}
	return responses, nil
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
	if cleanDAVPath(cleanPath) != "/dav/principals" {
		writeDAVError(w, http.StatusForbidden, "supported-report")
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
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, out.String())
}

func (h *DavServer) selectACLReportProperties(r *http.Request, user *store.User, responses []response, requested *reportProp) ([]response, error) {
	if requested == nil {
		return responses, nil
	}
	propfindRequest := &propfindRequest{Prop: &propfindPropQuery{propertySelection: requested.propertySelection}}
	if err := h.decoratePropfindResponses(r.Context(), r, user, responses, decorationMaskFor(propfindRequest)); err != nil {
		return nil, err
	}
	for i := range responses {
		if len(responses[i].Propstat) != 0 {
			filtered, err := filterPropfindResponse(r.Context(), responses[i], propfindRequest)
			if err != nil {
				return nil, err
			}
			responses[i] = filtered
		}
	}
	return responses, nil
}

func (h *DavServer) isDAVCollection(ctx context.Context, user *store.User, cleanPath string) bool {
	cleanPath = cleanDAVPath(cleanPath)
	if cleanPath == "/dav" || cleanPath == "/dav/calendars" || cleanPath == "/dav/addressbooks" || cleanPath == "/dav/principals" {
		return true
	}
	target := parsedDAVTarget(ctx, cleanPath)
	if target.Valid && !target.Resource && target.CollectionSegment != "" {
		return true
	}
	_, ok := h.davRegistry().registeredExtensionCollection(cleanPath)
	return ok
}

func xmlRootName(body []byte) (xml.Name, error) {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	for {
		token, err := decoder.Token()
		if err != nil {
			return xml.Name{}, err
		}
		if start, ok := token.(xml.StartElement); ok {
			return start.Name, nil
		}
	}
}

func directXMLChildNames(body []byte) ([]xml.Name, error) {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	depth := 0
	var names []xml.Name
	for {
		token, err := decoder.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return names, nil
			}
			return nil, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if depth == 1 {
				names = append(names, token.Name)
			}
			depth++
		case xml.EndElement:
			depth--
		}
	}
}

func countXMLName(names []xml.Name, want xml.Name) int {
	count := 0
	for _, name := range names {
		if name == want {
			count++
		}
	}
	return count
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
	principalPath := path.Clean(parsed.Path)
	segments := strings.Split(strings.Trim(strings.TrimPrefix(principalPath, "/dav/principals"), "/"), "/")
	if !strings.HasPrefix(principalPath, "/dav/principals/") || len(segments) != 1 {
		return 0, false
	}
	id, err := strconv.ParseInt(segments[0], 10, 64)
	return id, err == nil && id > 0
}
