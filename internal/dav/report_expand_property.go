package dav

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// DAV:expand-property (RFC 3253 §3.8) reports the properties its DAV:property
// elements name. Nesting DAV:property children under an href-valued property
// replaces its DAV:href children with DAV:response elements carrying that
// nested selection; a property without nested selections keeps its own value.

// expandedHrefProperty is the expanded value of one href-valued property: the
// DAV:response elements standing in for its DAV:href children.
type expandedHrefProperty struct {
	Response []response `xml:"d:response"`
}

// expandPropertyExpander turns one property's hrefs into the responses that
// replace them. It reports expanded=false when the request names the property
// without nesting anything under it, which RFC 3253 §3.8 answers with the
// property's own value. It is nil on a request that is not an expand-property
// report, leaving the property filter behaving exactly as PROPFIND needs.
type expandPropertyExpander func(spec *propfindPropertySpec, hrefs []string) (responses []response, expanded bool, err error)

type expandXMLPropertyExpander func(property XMLProperty) (expanded XMLProperty, ok bool, err error)

type expandedXMLPropertyItem struct {
	token    xml.Token
	response *response
}

type expandedXMLPropertyValue struct {
	// lang is the xml:lang of the property element the items stood in.
	lang  string
	items []expandedXMLPropertyItem
}

func (v expandedXMLPropertyValue) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	if err := enc.EncodeToken(withLangAttr(start, v.lang)); err != nil {
		return err
	}
	for _, item := range v.items {
		if item.response != nil {
			if err := enc.EncodeElement(*item.response, xml.StartElement{Name: xml.Name{Local: "d:response"}}); err != nil {
				return err
			}
			continue
		}
		if err := enc.EncodeToken(item.token); err != nil {
			return err
		}
	}
	return enc.EncodeToken(start.End())
}

// expandPropertyBudget bounds what an expand-property report builds before
// the encoder's multistatus ceiling would refuse it: the DAV:response
// elements it answers with, nested ones included, and the octets they encode
// to. Every response -- the report's own, top level, and each one an
// expansion substitutes for an href -- is reserved and charged as it is
// finished (propfindBudget), before the next resource is read, so the report
// stops at the first response past the ceiling rather than holding every
// resource's decorated response until the answer is encoded. What is charged
// is part of the answer's encoding, so a report the encoder would accept is
// never stopped.
type expandPropertyBudget struct {
	// remaining is how many more DAV:response elements may be reserved.
	remaining int
	// octets is what the answer may still encode to; spent is how much
	// it has been charged.
	octets multistatusByteBudget
	spent  int
	// sources is what the stored dead property values the report expands
	// may still total, read before their hrefs are replaced and charged to
	// octets as responses. It starts at the multistatus ceiling: an answer
	// that fits it can hold no larger expansions, so a report whose sources
	// pass it is refused with 507 rather than read whole.
	sources multistatusByteBudget
	// referenced holds each referenced resource expanded so far, so a
	// resource many hrefs name is read and built once, and each further href
	// naming it is answered from that build -- reserved and charged again,
	// since each is in the answer again.
	referenced map[expandReferenceKey]expandedReference
}

// expandReferenceKey names one expansion of a referenced resource: its
// resolved path, with the member segment where it names a member, since a %2F
// there decodes to the path of another URI; the nested selection it is
// reported with, identified by where the request body holds it; and the depth
// left below it.
type expandReferenceKey struct {
	path   string
	member string
	nested *expandPropertyElement
	count  int
	depth  int
}

// expandedReference is what one expansion of a referenced resource gave: its
// responses and how many DAV:response elements building them reserved, the
// ones nested in them included; or notFound for a resource answered 404
// under each href naming it.
type expandedReference struct {
	responses []response
	count     int
	notFound  bool
}

func (h *DavServer) newExpandPropertyBudget() *expandPropertyBudget {
	maxResponses, maxBytes := h.multistatusLimits()
	return &expandPropertyBudget{remaining: maxResponses, octets: multistatusByteBudget{remaining: maxBytes}, sources: multistatusByteBudget{remaining: maxBytes}, referenced: make(map[expandReferenceKey]expandedReference)}
}

func (b *expandPropertyBudget) reserve(count int) error {
	if b == nil || count < 0 || count > b.remaining {
		return errMultistatusTooLarge
	}
	b.remaining -= count
	return nil
}

// charge spends octets of the byte budget, refusing what passes it.
func (b *expandPropertyBudget) charge(octets int) error {
	if octets > b.octets.remaining {
		b.octets.remaining = -1
		return errMultistatusTooLarge
	}
	b.octets.remaining -= octets
	b.spent += octets
	return nil
}

// chargeResponses charges what responses encode to, less already, the octets
// of their nested expansions charged while they were built.
func (b *expandPropertyBudget) chargeResponses(responses []response, already int) error {
	n, err := b.octets.spendBatch(responses, already)
	b.spent += n
	return err
}

func (b *expandPropertyBudget) mark() int { return b.spent }

// keep reserves a finished batch and charges what it encodes to, less what
// the expansions nested in it were charged since mark: those octets are part
// of the batch's encoding, so they are charged once.
func (b *expandPropertyBudget) keep(batch []response, mark int) error {
	if err := b.reserve(len(batch)); err != nil {
		return err
	}
	return b.chargeResponses(batch, b.spent-mark)
}

func (b *expandPropertyBudget) bytes() *multistatusByteBudget { return &b.octets }

// expandProperty applies the request's expander to one property. It sits on
// propfindRequest so one property-filter path serves PROPFIND and
// expand-property alike, rather than either growing a second copy of the
// present, absent and forbidden rules the table encodes.
func (r *propfindRequest) expandProperty(spec *propfindPropertySpec, src *prop) (XMLProperty, bool) {
	if r == nil || r.expand == nil {
		return XMLProperty{}, false
	}
	if spec.expandValue != nil {
		expanded, ok := r.expandCustomXMLProperty(XMLProperty{Name: spec.qname(), Value: spec.expandValue(src)})
		if !ok {
			return XMLProperty{}, false
		}
		expanded.Name = spec.emptyName
		return expanded, true
	}
	if spec.hrefs == nil {
		return XMLProperty{}, false
	}
	responses, expanded, err := r.expand(spec, spec.hrefs(src))
	if err != nil && r.expandErr == nil {
		r.expandErr = err
	}
	if !expanded {
		return XMLProperty{}, false
	}
	return XMLProperty{Name: spec.emptyName, Value: expandedHrefProperty{Response: responses}}, true
}

func (r *propfindRequest) expandCustomXMLProperty(property XMLProperty) (XMLProperty, bool) {
	if r == nil || r.expandXML == nil {
		return XMLProperty{}, false
	}
	expanded, ok, err := r.expandXML(property)
	if err != nil && r.expandErr == nil {
		r.expandErr = err
	}
	return expanded, ok
}

// expandPropertyMaxDepth bounds how many referenced-resource edges one report
// may traverse. The request parser rejects a body that would exceed it.
const expandPropertyMaxDepth = 5

func parseExpandPropertyRequest(body []byte) (*expandPropertyRequest, error) {
	decoder, start, fault := openReportBody(body, davQName(reportNameExpandProperty))
	if fault != nil {
		return nil, fault
	}
	if fault := checkAttributes(start, "DAV:expand-property", malformedReport); fault != nil {
		return nil, fault
	}

	request := &expandPropertyRequest{XMLName: start.Name}
	if fault := walkElementChildren(decoder, start, "DAV:expand-property", malformedReport, func(dec *xml.Decoder, child xml.StartElement) *reportGrammarFault {
		if child.Name != davQName("property") {
			return malformedReport("DAV:expand-property carries unexpected %s", xmlNameString(child.Name))
		}
		property, fault := decodeExpandPropertyElement(dec, child, 1)
		if fault != nil {
			return fault
		}
		request.Property = append(request.Property, property)
		return nil
	}); fault != nil {
		return nil, fault
	}
	if err := expectXMLDocumentEnd(decoder); err != nil {
		return nil, err
	}
	return request, nil
}

func decodeExpandPropertyElement(decoder *xml.Decoder, start xml.StartElement, level int) (expandPropertyElement, *reportGrammarFault) {
	if level > expandPropertyMaxDepth+1 {
		return expandPropertyElement{}, malformedReport("DAV:expand-property nesting exceeds the supported depth")
	}
	if fault := checkAttributes(start, "DAV:property", malformedReport, "name", "namespace"); fault != nil {
		return expandPropertyElement{}, fault
	}
	name, present := attributeValue(start, "name")
	if !present || !validXMLNCName(name) {
		return expandPropertyElement{}, malformedReport("DAV:property carries no valid name attribute")
	}
	namespace, present := attributeValue(start, "namespace")
	if !present {
		namespace = namespaceDAV
	}

	property := expandPropertyElement{Name: name, Namespace: namespace}
	if fault := walkElementChildren(decoder, start, "DAV:property", malformedReport, func(dec *xml.Decoder, child xml.StartElement) *reportGrammarFault {
		if child.Name != davQName("property") {
			return malformedReport("DAV:property carries unexpected %s", xmlNameString(child.Name))
		}
		nested, fault := decodeExpandPropertyElement(dec, child, level+1)
		if fault != nil {
			return fault
		}
		property.Property = append(property.Property, nested)
		return nil
	}); fault != nil {
		return expandPropertyElement{}, fault
	}
	return property, nil
}

// reportExpandProperty answers a DAV:expand-property REPORT against any
// resource the PROPFIND builders can describe, which is every resource CalCard
// exposes. Routing the target through those builders is what makes the reported
// property set the requested one on calendar collections and calendar object
// resources as well as on the DAV root.
//
// RFC 3253 §3.6 applies the report to the target and to every member the
// Depth header reaches, Depth 0 when it is absent; the referenced resources
// an expansion substitutes are each reported alone.
func (h *DavServer) reportExpandProperty(w http.ResponseWriter, r *http.Request, user *store.User, targetPath string, req *expandPropertyRequest) {
	depth, ok := reportDepth(r)
	if !ok {
		http.Error(w, "invalid Depth header", http.StatusBadRequest)
		return
	}
	budget := h.newExpandPropertyBudget()
	responses, err := h.expandPropertyResponses(r.Context(), r, user, targetPath, depth, expandPropertyList(req), expandPropertyMaxDepth, budget)
	if err != nil {
		// The target is resolved by the PROPFIND builders, so a failure to
		// resolve it means here what it means there: a principal holding no
		// read on it is answered as for a target that is not there.
		if errors.Is(err, errForbidden) {
			writeNeedPrivileges(w, targetPath, "read")
			return
		}
		// The request was validated before the build began, so a failure the
		// build does not name is the server's own, as under PROPFIND.
		status := serverFailureStatus(err)
		switch {
		case errors.Is(err, errMultistatusTooLarge) || errors.Is(err, errTooManyCandidateRows):
			status = http.StatusInsufficientStorage
		case isAmbiguousCollection(err):
			status = http.StatusConflict
		case errors.Is(err, store.ErrNotFound) || errors.Is(err, http.ErrNotSupported):
			status = http.StatusNotFound
		}
		h.logger().Error("Report", "expand-property failed for %s (status %d): %v", targetPath, status, err)
		writeStatusText(w, status)
		return
	}
	h.writeReportMultiStatus(w, r, reportNameExpandProperty, responses, "")
}

// expandPropertyResponses builds the DAV:response for the resource at
// targetPath, and for the members targetDepth reaches, with each named
// href-valued property expanded. depth bounds the recursion the request's own
// nesting drives.
func (h *DavServer) expandPropertyResponses(ctx context.Context, r *http.Request, user *store.User, targetPath, targetDepth string, properties []expandPropertyElement, depth int, budget *expandPropertyBudget) ([]response, error) {
	query, err := propfindQueryFromExpandProperties(properties)
	if err != nil {
		return nil, err
	}
	request := &propfindRequest{Prop: query}
	if request.Prop == nil {
		// RFC 3253 §3.8 names the reported properties in the body; a body
		// naming none reports the resource with no properties at all.
		request.Prop = &propfindPropQuery{}
	}
	if depth > 0 {
		referenceBase := davHrefReferenceBase(ctx, targetPath)
		request.expand = func(spec *propfindPropertySpec, hrefs []string) ([]response, bool, error) {
			nested, ok := nestedExpandProperties(properties, spec.qname())
			if !ok {
				return nil, false, nil
			}
			responses, err := h.expandReferencedResources(ctx, r, user, referenceBase, hrefs, nested, depth-1, budget)
			return responses, true, err
		}
		request.expandXML = func(property XMLProperty) (XMLProperty, bool, error) {
			nested, ok := nestedExpandProperties(properties, property.Name)
			if !ok {
				return XMLProperty{}, false, nil
			}
			value, expanded, err := h.expandXMLPropertyValue(ctx, r, user, referenceBase, property, nested, depth-1, budget)
			if err != nil || !expanded {
				return XMLProperty{}, expanded, err
			}
			return XMLProperty{Name: property.Name, Value: value}, true, nil
		}
	}
	// The build finishes, reserves and charges its responses a batch at a
	// time, the top-level ones as well as those substituted for an href.
	build := h.newPropfindBuild(r, user, request, budget)
	if request.expandXML != nil {
		// RFC 3253 §3.8 replaces the hrefs of a dead property the request
		// nests DAV:property elements under with responses, so its stored
		// value is not what the answer carries and cannot be measured
		// against the answer's budget; the responses substituted are
		// charged as they are built instead, and the stored values read to
		// find them are bounded by their own budget. A dead property named
		// without nesting is answered as stored, so it is read and charged
		// by what it renders to, as PROPFIND charges it.
		for _, name := range build.mask.deadNames {
			if _, nested := nestedExpandProperties(properties, xml.Name{Space: name.NamespaceURI, Local: name.LocalName}); nested {
				build.mask.deadSourceNames = append(build.mask.deadSourceNames, name)
			}
		}
		if len(build.mask.deadSourceNames) > 0 {
			build.mask.deadSources = &budget.sources
		}
	}
	responses, err := build.build(ctx, targetPath, targetDepth)
	if err != nil {
		return nil, err
	}
	if request.expandErr != nil {
		return nil, request.expandErr
	}
	return responses, nil
}

// expandReferencedResources reads the resources one property's hrefs name.
// Unreadable references become 404 responses so every href is replaced without
// revealing whether the resource is absent or merely inaccessible. So does an
// href whose collection name two collections share: it names no one resource,
// which fails that href and not the report.
//
// Each referenced resource is read and built once per selection however many
// hrefs name it, and every response substituted for an href is reserved and
// charged before it is kept: the report stops at the first expansion that
// passes the ceiling, and reads nothing more once it has.
func (h *DavServer) expandReferencedResources(ctx context.Context, r *http.Request, user *store.User, sourcePath string, hrefs []string, nested []expandPropertyElement, depth int, budget *expandPropertyBudget) ([]response, error) {
	var expanded []response
	for _, href := range hrefs {
		if budget.octets.remaining < 0 {
			return nil, errMultistatusTooLarge
		}
		notFound := []response{{Href: strings.TrimSpace(href), Status: httpStatusNotFound}}
		target, ok := h.referencedTarget(href, sourcePath, r)
		if !ok {
			if err := budget.keep(notFound, budget.mark()); err != nil {
				return nil, err
			}
			expanded = append(expanded, notFound...)
			continue
		}
		referenced, err := h.expandReference(ctx, r, user, target, nested, depth, budget)
		if err != nil {
			return nil, err
		}
		if referenced.notFound {
			if err := budget.keep(notFound, budget.mark()); err != nil {
				return nil, err
			}
			referenced.responses = notFound
		}
		expanded = append(expanded, referenced.responses...)
	}
	return expanded, nil
}

// referencedTarget parses the resource href names as the dispatcher parses a
// Request-URI, so an expansion reaches exactly what a GET of the href would:
// a member segment keeps the slash it writes %2F, and a URI the dispatcher
// serves nothing at (unservableTargetStatus) names nothing.
func (h *DavServer) referencedTarget(href, sourcePath string, r *http.Request) (davTarget, bool) {
	resolved, ok := h.resolveDAVHrefReference(href, sourcePath, r)
	if !ok {
		return davTarget{}, false
	}
	probe := &http.Request{Method: http.MethodGet, URL: resolved}
	if unservableTargetStatus(probe) != 0 {
		return davTarget{}, false
	}
	return parseRequestDAVTarget(probe), true
}

// expandReference is the expansion of the resource target names under nested:
// read and built the first time the report reaches it, its responses reserved
// and charged as they are built, and taken from that build every later time --
// reserved again for every response it holds, nested ones included, and
// charged again for what it encodes to, since each reuse is in the answer
// again.
func (h *DavServer) expandReference(ctx context.Context, r *http.Request, user *store.User, target davTarget, nested []expandPropertyElement, depth int, budget *expandPropertyBudget) (expandedReference, error) {
	key := expandReferenceKey{path: target.CleanPath, member: target.MemberSegment, count: len(nested), depth: depth}
	if len(nested) > 0 {
		key.nested = &nested[0]
	}
	if cached, ok := budget.referenced[key]; ok {
		if cached.notFound {
			return cached, nil
		}
		if err := budget.reserve(cached.count); err != nil {
			return expandedReference{}, err
		}
		return cached, budget.chargeResponses(cached.responses, 0)
	}
	reservedBefore := budget.remaining
	referenced, err := h.expandPropertyResponses(withDAVTarget(ctx, target), r, user, target.CleanPath, "0", nested, depth, budget)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) ||
			isPrivilegeNotGranted(err) || errors.Is(err, http.ErrNotSupported) || isAmbiguousCollection(err) {
			budget.referenced[key] = expandedReference{notFound: true}
			return expandedReference{notFound: true}, nil
		}
		return expandedReference{}, err
	}
	result := expandedReference{responses: referenced, count: reservedBefore - budget.remaining}
	budget.referenced[key] = result
	return result, nil
}

func (h *DavServer) expandXMLPropertyValue(ctx context.Context, r *http.Request, user *store.User, sourcePath string, property XMLProperty, nested []expandPropertyElement, depth int, budget *expandPropertyBudget) (expandedXMLPropertyValue, bool, error) {
	encoded, err := marshalXMLPropertyForExpansion(property)
	if err != nil {
		return expandedXMLPropertyValue{}, false, err
	}
	decoder := xml.NewDecoder(bytes.NewReader(encoded))
	var value expandedXMLPropertyValue
	for {
		token, err := decoder.Token()
		if err != nil {
			return expandedXMLPropertyValue{}, false, err
		}
		if start, ok := token.(xml.StartElement); ok {
			value.lang = inScopeLang(start, "")
			break
		}
	}

	expanded := false
	// A value may hold elements of the property's own name, so the property
	// ends at the end tag met with no element of its value still open.
	open := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return expandedXMLPropertyValue{}, false, io.ErrUnexpectedEOF
			}
			return expandedXMLPropertyValue{}, false, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if token.Name == davQName("href") {
				var href string
				if err := decoder.DecodeElement(&href, &token); err != nil {
					return expandedXMLPropertyValue{}, false, err
				}
				responses, err := h.expandReferencedResources(ctx, r, user, sourcePath, []string{href}, nested, depth, budget)
				if err != nil {
					return expandedXMLPropertyValue{}, false, err
				}
				for i := range responses {
					response := responses[i]
					value.items = append(value.items, expandedXMLPropertyItem{response: &response})
				}
				expanded = true
				continue
			}
			open++
			value.items = append(value.items, expandedXMLPropertyItem{token: cleanExpandedXMLToken(token)})
		case xml.EndElement:
			if open == 0 {
				return value, expanded, nil
			}
			open--
			value.items = append(value.items, expandedXMLPropertyItem{token: xml.CopyToken(token)})
		default:
			// The property's text is answered as it is kept, so it is charged
			// as it is read: a large dead property expanded many times stops
			// at the ceiling rather than being held until the answer is
			// encoded.
			if text, ok := token.(xml.CharData); ok {
				if err := budget.charge(len(text)); err != nil {
					return expandedXMLPropertyValue{}, false, err
				}
			}
			value.items = append(value.items, expandedXMLPropertyItem{token: xml.CopyToken(token)})
		}
	}
}

func marshalXMLPropertyForExpansion(property XMLProperty) ([]byte, error) {
	var body bytes.Buffer
	encoder := xml.NewEncoder(&body)
	start := xml.StartElement{
		Name: property.Name,
		Attr: []xml.Attr{{Name: xml.Name{Local: "xmlns:d"}, Value: namespaceDAV}},
	}
	if property.Value == nil {
		if err := encoder.EncodeToken(start); err != nil {
			return nil, err
		}
		if err := encoder.EncodeToken(start.End()); err != nil {
			return nil, err
		}
	} else if err := encoder.EncodeElement(property.Value, start); err != nil {
		return nil, err
	}
	if err := encoder.Flush(); err != nil {
		return nil, err
	}
	return body.Bytes(), nil
}

func cleanExpandedXMLToken(start xml.StartElement) xml.Token {
	clean := xml.StartElement{Name: start.Name}
	for _, attr := range start.Attr {
		if attr.Name.Local == "xmlns" || attr.Name.Space == "xmlns" {
			continue
		}
		clean.Attr = append(clean.Attr, attr)
	}
	return clean
}

func expandPropertyList(req *expandPropertyRequest) []expandPropertyElement {
	if req == nil {
		return nil
	}
	return req.Property
}

// nestedExpandProperties returns the DAV:property children the request nests
// under one property, which select the properties its substituted responses
// carry. ok is false when the request names the property without nesting
// anything: RFC 3253 §3.8 makes nesting the request to expand, so a bare name
// asks for the property's own value.
func nestedExpandProperties(properties []expandPropertyElement, name xml.Name) ([]expandPropertyElement, bool) {
	for _, property := range properties {
		if property.Namespace != name.Space || property.Name != name.Local {
			continue
		}
		if len(property.Property) == 0 {
			return nil, false
		}
		return property.Property, true
	}
	return nil, false
}

// propfindQueryFromExpandProperties builds the property selection an
// expand-property body names. The names are re-emitted as a DAV:prop document
// and decoded through the same struct tags a PROPFIND body goes through, so the
// two methods cannot disagree about what a property name selects and a name the
// server does not define lands in CustomXML for its 404 exactly as it would
// under PROPFIND.
func propfindQueryFromExpandProperties(properties []expandPropertyElement) (*propfindPropQuery, error) {
	if len(properties) == 0 {
		return nil, nil
	}
	var body bytes.Buffer
	encoder := xml.NewEncoder(&body)
	root := xml.StartElement{Name: xml.Name{Space: namespaceDAV, Local: "prop"}}
	if err := encoder.EncodeToken(root); err != nil {
		return nil, err
	}
	for _, property := range properties {
		name := xml.Name{Space: property.Namespace, Local: property.Name}
		if name.Local == "" {
			continue
		}
		if name.Space == "" {
			name.Space = namespaceDAV
		}
		start := xml.StartElement{Name: name}
		if err := encoder.EncodeToken(start); err != nil {
			return nil, err
		}
		if err := encoder.EncodeToken(start.End()); err != nil {
			return nil, err
		}
	}
	if err := encoder.EncodeToken(root.End()); err != nil {
		return nil, err
	}
	if err := encoder.Flush(); err != nil {
		return nil, err
	}
	var query propfindPropQuery
	if err := safeUnmarshalXML(body.Bytes(), &query); err != nil {
		return nil, err
	}
	return &query, nil
}
