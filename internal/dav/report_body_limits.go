package dav

import (
	"bytes"
	"encoding/xml"
	"fmt"
)

// maxRecursiveGrammarDepth is the ceiling the recursive decoders hold
// themselves to. checkReportBodyLimits normally refuses a deep body before they
// run, but an operator can set that budget to unlimited, and unbounded
// recursion would then grow the goroutine stack until the runtime kills the
// process -- a failure mode no configuration value should be able to produce.
// It sits far above any nesting RFC 4791 defines, so it never decides the
// answer to a body the configured limit would have accepted.
const maxRecursiveGrammarDepth = 1000

// checkReportBodyLimits refuses a REPORT body whose element nesting or filter
// size is past what this server will evaluate. RFC 4791 §11 asks a server to
// take adequate precautions against a report crafted to spend its CPU and
// memory: both recursive REPORT grammars -- CALDAV:comp-filter and the
// CALDAV:comp of CALDAV:calendar-data -- descend once per nested element, and
// each filter element, CalDAV or CardDAV, is evaluated against every candidate
// resource.
//
// It measures the body once, iteratively, ahead of every decode, because the
// permissive struct decode recurses through the same body the grammar pass
// later re-reads: a bound applied only in the grammar pass would be applied
// after the cost had already been paid.
//
// Depth is measured over the whole document, since every recursive decoder
// descends with it. The element count is scoped to the two filter grammars,
// where a legitimate body carries a handful of elements and each one multiplies
// the collection scan. CardDAV filter and address-data subtrees also share a
// byte budget, and address-data selectors have a count limit: their names and
// text are work repeated per contact even when the filter itself is small. The
// property selectors are bounded by the distinct names they request, each of
// which is answered in every DAV:response.
func (h *DavServer) checkReportBodyLimits(body []byte) *reportGrammarFault {
	maxQueryBytes, maxAddressProperties := h.cardDAVQueryLimits()
	scanner := reportBodyScanner{
		maxDepth:             h.reportElementDepthLimit(),
		maxFilterElements:    h.filterElementLimit(),
		maxQueryBytes:        maxQueryBytes,
		maxAddressProperties: maxAddressProperties,
		properties:           requestedPropertyCounter{limit: h.requestedPropertyLimit()},
	}

	decoder := xml.NewDecoder(bytes.NewReader(body))
	decoder.Entity = xml.HTMLEntity
	for {
		startOffset := decoder.InputOffset()
		token, err := decoder.Token()
		if err != nil {
			// The end of the body, or a body this pass cannot tokenize: the
			// latter is left to the decoders, whose reporting of a malformed
			// body is the more specific one.
			return nil
		}
		switch token := token.(type) {
		case xml.StartElement:
			if fault := scanner.start(token); fault != nil {
				return fault
			}
		case xml.EndElement:
			scanner.end()
		}
		if fault := scanner.account(decoder.InputOffset() - startOffset); fault != nil {
			return fault
		}
	}
}

// reportBodyScanner holds the limits checkReportBodyLimits measures a body
// against and what it has counted so far.
type reportBodyScanner struct {
	maxDepth, maxFilterElements, maxQueryBytes, maxAddressProperties int

	properties                                                                          requestedPropertyCounter
	depth, filterDepth, filterElements, queryDepth, addressDataDepth, addressProperties int
	filterSpace                                                                         string
	queryBytes                                                                          int64
}

// start counts one start element and returns the fault of a limit it passes.
func (s *reportBodyScanner) start(token xml.StartElement) *reportGrammarFault {
	s.depth++
	if s.properties.start(token, s.depth) {
		return malformedReport("REPORT body requests more than the %d distinct properties this server answers", s.properties.limit)
	}
	if s.queryDepth == 0 && (token.Name == cardDAVQName("filter") || token.Name == cardDAVQName("address-data")) {
		s.queryDepth = s.depth
	}
	if s.addressDataDepth == 0 && token.Name == cardDAVQName("address-data") {
		s.addressDataDepth = s.depth
	}
	if s.addressDataDepth > 0 && token.Name == cardDAVQName("prop") {
		s.addressProperties++
		if s.addressProperties > s.maxAddressProperties {
			return malformedReport("CARDDAV:address-data carries more than the %d properties this server selects", s.maxAddressProperties)
		}
	}
	if s.filterDepth == 0 && isReportFilterName(token.Name) {
		s.filterDepth = s.depth
		s.filterSpace = token.Name.Space
	}
	if s.filterDepth > 0 {
		s.filterElements++
		if s.filterElements > s.maxFilterElements {
			return filterBudgetFault(s.filterSpace,
				fmt.Sprintf("carries more than the %d elements this server evaluates", s.maxFilterElements))
		}
	}
	if s.depth > s.maxDepth {
		if s.filterDepth > 0 {
			return filterBudgetFault(s.filterSpace,
				fmt.Sprintf("nests deeper than the %d elements this server evaluates", s.maxDepth))
		}
		return malformedReport("REPORT body nests deeper than the %d elements this server reads", s.maxDepth)
	}
	return nil
}

// end counts one end element.
func (s *reportBodyScanner) end() {
	if s.filterDepth > 0 && s.depth == s.filterDepth {
		s.filterDepth = 0
		s.filterSpace = ""
	}
	s.properties.end(s.depth)
	s.depth--
}

// account charges the consumed wire bytes of one token to the CardDAV query
// budget while inside a CardDAV filter or address-data subtree.
func (s *reportBodyScanner) account(consumed int64) *reportGrammarFault {
	if s.queryDepth > 0 {
		// Count wire bytes, including attributes and markup, so long names
		// cannot replace long text as work repeated for every contact.
		s.queryBytes += consumed
		if s.queryBytes > int64(s.maxQueryBytes) {
			return malformedReport("CardDAV query metadata exceeds %d bytes", s.maxQueryBytes)
		}
		if s.depth < s.queryDepth {
			s.queryDepth = 0
		}
	}
	if s.addressDataDepth > s.depth {
		s.addressDataDepth = 0
	}
	return nil
}

// isReportFilterName reports whether name is one of the two REPORT filter
// elements whose size is bounded: CALDAV:filter (RFC 4791 §9.7) and
// CARDDAV:filter (RFC 6352 §10.5).
func isReportFilterName(name xml.Name) bool {
	return name == calDAVQName("filter") || name == cardDAVQName("filter")
}

// filterBudgetFault names the failure a filter past the server's element or
// nesting budget raises, which differs by grammar because the two
// specifications do. RFC 4791 §7.8.7 defines CALDAV:valid-filter, broad enough
// to carry a validity bound of the server's own. RFC 6352 defines no
// counterpart, and §8.5 and §8.6 scope CARDDAV:supported-filter to a filter
// naming a vCard property or parameter the server cannot query -- which a
// filter of well-formed elements does not do -- so a CardDAV filter past the
// budget violates no named precondition and answers 400, the general rule for a
// body no precondition reaches.
func filterBudgetFault(namespace, reason string) *reportGrammarFault {
	if namespace == namespaceCardDAV {
		return malformedReport("CARDDAV:filter %s", reason)
	}
	return invalidFilter("CALDAV:filter %s", reason)
}
