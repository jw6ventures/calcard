package dav

import (
	"cmp"
	"context"
	"encoding/xml"
	"slices"
	"strings"
)

// propfindKindOf classifies a built response by its resourcetype, falling back
// to the member its href names, or failing that its extension, for object
// resources.
func propfindKindOf(resp response) propfindResourceKind {
	src := resp.Propstat[0].Prop
	rtype := src.ResourceType
	if rtype == nil {
		rtype = &resourceType{}
	}
	href := normalizeDAVHref(resp.Href)
	target := parseDAVTarget(href)
	member := target.Valid && target.Resource
	switch {
	case rtype.Principal != nil:
		return kindPrincipal
	case rtype.Calendar != nil:
		return kindCalendarCollection
	case rtype.AddressBook != nil:
		return kindAddressBookCollection
	case member && target.Domain == davPathCalendar:
		return kindCalendarObject
	case member && target.Domain == davPathAddressBook:
		return kindAddressObject
	// The suffix covers an object whose href does not parse as a member path.
	case strings.HasSuffix(href, ".ics"):
		return kindCalendarObject
	case strings.HasSuffix(href, ".vcf"):
		return kindAddressObject
	default:
		return kindGenericCollection
	}
}

// propfindSelection is the part of the property filter that depends on the
// request alone. A PROPFIND or REPORT asks the same question of every resource
// it reaches, so this is derived once per request and shared by every
// response, rather than rebuilt per response at a cost that would scale with
// responses times requested names.
type propfindSelection struct {
	// specs are the requested rows of propfindPropertyTable, in table order.
	specs []*propfindPropertySpec
	// custom lists each requested name outside the table once, in the order
	// the request first names it. RFC 4918 §9.1 answers a property in one
	// propstat, so a name the request repeats is still answered once.
	custom      []xml.Name
	customIndex map[xml.Name]int
	// noneAnswered is the 404 tail of every response that carries none of
	// the custom names, shared by all of them.
	noneAnswered requestedNames
}

func newPropfindSelection(q *propfindPropQuery) *propfindSelection {
	selection := &propfindSelection{}
	for i := range propfindPropertyTable {
		if spec := &propfindPropertyTable[i]; spec.requested(q) {
			selection.specs = append(selection.specs, spec)
		}
	}
	for _, name := range q.CustomXML {
		// a name with no local part names nothing the table or dead properties can answer
		if name.Local == "" {
			continue
		}
		if _, seen := selection.customIndex[name]; seen {
			continue
		}
		if selection.customIndex == nil {
			selection.customIndex = make(map[xml.Name]int)
		}
		selection.customIndex[name] = len(selection.custom)
		selection.custom = append(selection.custom, name)
	}
	selection.noneAnswered = requestedNames{all: selection.custom}
	return selection
}

// selected returns the request's propfindSelection, deriving it on first use.
func (r *propfindRequest) selected() *propfindSelection {
	if r.selection == nil {
		r.selection = newPropfindSelection(r.Prop)
	}
	return r.selection
}

// customAnswer pairs a requested custom name, by its index in
// propfindSelection.custom, with the source property that answers it.
type customAnswer struct {
	requested int
	source    int
}

// customAnswers finds the requested custom names the source carries, in
// request order. It walks the source's properties rather than the request's
// names, so its cost follows what the resource holds and not the length of
// the request. Where the source repeats a name its first property answers.
func (s *propfindSelection) customAnswers(src *prop) []customAnswer {
	if len(s.custom) == 0 || len(src.CustomXML) == 0 {
		return nil
	}
	var answers []customAnswer
	for i := range src.CustomXML {
		if requested, ok := s.customIndex[src.CustomXML[i].Name]; ok {
			answers = append(answers, customAnswer{requested: requested, source: i})
		}
	}
	slices.SortFunc(answers, func(a, b customAnswer) int {
		return cmp.Or(cmp.Compare(a.requested, b.requested), cmp.Compare(a.source, b.source))
	})
	return slices.CompactFunc(answers, func(a, b customAnswer) bool { return a.requested == b.requested })
}

// filterPropfindResponseForKind rebuilds the response's propstats from the
// property table: requested properties the kind defines land in the 200
// propstat, requested properties it lacks land in a 404 propstat rendered as
// empty elements per RFC 4918 §9.1.
func filterPropfindResponseForKind(resp response, req *propfindRequest, kind propfindResourceKind) response {
	if req == nil || req.Prop == nil || len(resp.Propstat) == 0 {
		return resp
	}
	selection := req.selected()
	src := resp.Propstat[0].Prop
	var okProp prop
	var okSet bool
	var notFoundNames []xml.Name
	var forbiddenNames []xml.Name
	for _, spec := range selection.specs {
		if spec.forbidden != nil && spec.forbidden(&src) {
			forbiddenNames = append(forbiddenNames, spec.emptyName)
			continue
		}
		dataSuppressed := req.suppressData && spec.dataSelector
		if dataSuppressed || spec.ok&kind == 0 || (spec.present != nil && !spec.present(&src)) {
			// Absent: the resource kind does not define the property, or the
			// source carries no value for it.
			notFoundNames = append(notFoundNames, spec.emptyName)
			continue
		}
		okSet = true
		if expanded, ok := req.expandProperty(spec, &src); ok {
			// RFC 3253 §3.8: the hrefs are replaced by a DAV:response for each
			// resource they reference, under the property's own name.
			okProp.setCustomXMLProperty(expanded)
			continue
		}
		if spec.emptyValue != nil && spec.emptyValue(&src) {
			// Present-empty: render an explicit empty element in the 200
			// propstat instead of copying a value that omitempty would drop.
			okProp.setCustomXMLProperty(XMLProperty{Name: spec.emptyName})
			continue
		}
		spec.copyValue(&okProp, &src, req.Prop)
	}
	answers := selection.customAnswers(&src)
	unanswered := &selection.noneAnswered
	if len(answers) > 0 {
		unanswered = &requestedNames{all: selection.custom, skip: make([]int, len(answers))}
	}
	for i, answer := range answers {
		property := src.CustomXML[answer.source]
		if expanded, ok := req.expandCustomXMLProperty(property); ok {
			property = expanded
		}
		okProp.setCustomXMLProperty(property)
		okSet = true
		unanswered.skip[i] = answer.requested
	}
	resp.Propstat = nil
	if okSet {
		resp.Propstat = append(resp.Propstat, propstat{Prop: okProp, Status: httpStatusOK})
	}
	if len(notFoundNames) > 0 || unanswered.len() > 0 {
		resp.Propstat = append(resp.Propstat, propstat{PropNames: notFoundNames, requested: unanswered, Status: httpStatusNotFound})
	}
	if len(forbiddenNames) > 0 {
		resp.Propstat = append(resp.Propstat, propstat{PropNames: forbiddenNames, Status: httpStatusForbidden})
	}
	if len(resp.Propstat) == 0 {
		resp.Propstat = []propstat{{Prop: prop{}, Status: httpStatusOK}}
	}
	return resp
}

// filterPropfindResponse routes a response to the property table with the
// right resource kind. Its only error is ctx's, from a CARDDAV:address-data
// conversion stopped because the request was cancelled; a card that cannot be
// converted is answered in the response itself (RFC 6352 §8.7).
func filterPropfindResponse(ctx context.Context, resp response, req *propfindRequest) (response, error) {
	if req == nil || req.Prop == nil || len(resp.Propstat) == 0 {
		return resp, nil
	}
	kind := propfindKindOf(resp)
	if kind == kindAddressObject {
		return filterAddressObjectPropfindResponse(ctx, resp, req)
	}
	return filterPropfindResponseForKind(resp, req, kind), nil
}

// filterAddressObjectPropfindResponse applies the address-data conversion
// precondition (RFC 6352 §8.7) before the generic property filtering. The
// conversion runs under ctx and its cancellation is returned as the error. A
// lock-null resource carries no card to convert, and is answered with the
// property table's 404 for its address-data beside its other properties.
func filterAddressObjectPropfindResponse(ctx context.Context, resp response, req *propfindRequest) (response, error) {
	if req == nil || req.Prop == nil || len(resp.Propstat) == 0 {
		return resp, nil
	}
	if !req.suppressData && req.Prop.AddressData != nil && resp.Propstat[0].Prop.AddressData != "" {
		converted, ok, err := addressDataForQuery(ctx, string(resp.Propstat[0].Prop.AddressData), req.Prop.AddressData)
		if err != nil {
			return response{}, err
		}
		if !ok {
			resp.Propstat = nil
			resp.Status = httpStatusNotAcceptable
			resp.Error = &responseError{SupportedAddressDataConversion: &struct{}{}}
			return resp, nil
		}
		// The converted data belongs to this response alone, so the propstat is
		// copied rather than rewritten where the caller built it.
		propstats := make([]propstat, len(resp.Propstat))
		copy(propstats, resp.Propstat)
		propstats[0].Prop.AddressData = cdataString(converted)
		resp.Propstat = propstats
	}
	resp.Status = ""
	resp.Error = nil
	return filterPropfindResponseForKind(resp, req, kindAddressObject), nil
}

// propnamePropfindResponse converts a fully built response into an RFC 4918
// §9.1 propname response: the names of the properties defined on the
// resource, without values.
func propnamePropfindResponse(resp response) response {
	if len(resp.Propstat) == 0 {
		return resp
	}
	kind := propfindKindOf(resp)
	src := resp.Propstat[0].Prop
	var names []xml.Name
	for i := range propfindPropertyTable {
		spec := &propfindPropertyTable[i]
		if spec.dataSelector {
			continue
		}
		if spec.ok&kind == 0 {
			continue
		}
		if spec.present != nil && !spec.alwaysDefined && !spec.present(&src) {
			continue
		}
		names = append(names, spec.emptyName)
	}
	for _, custom := range src.CustomXML {
		names = append(names, custom.Name)
	}
	resp.Propstat = []propstat{{PropNames: names, Status: httpStatusOK}}
	return resp
}
