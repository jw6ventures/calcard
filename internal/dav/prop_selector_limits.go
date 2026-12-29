package dav

import (
	"bytes"
	"context"
	"encoding/xml"
	"math"
	"net/http"
)

const (
	// minPropertyElementBytes is the length of the shortest element that can
	// name a property, "<a/>".
	minPropertyElementBytes = 4
)

// requestedPropertyCounter counts the distinct property names a request body
// selects: the children of each DAV:prop (RFC 4918 §14.18) and DAV:include
// (§14.8), and each DAV:property of DAV:expand-property (RFC 3253 §3.8).
// Every selected name is answered in every DAV:response, so the count is
// bounded from the raw body, before a decoder materializes the list. A name
// repeated within the body counts once, because it is answered once. With the
// limit turned off it records nothing, since no count can exceed it.
type requestedPropertyCounter struct {
	limit     int
	propDepth int
	names     map[xml.Name]struct{}
}

// start records one start element at the given document depth and reports
// whether the body now names more distinct properties than the limit.
func (c *requestedPropertyCounter) start(element xml.StartElement, depth int) bool {
	if c.limit == math.MaxInt {
		return false
	}
	var name xml.Name
	switch {
	case c.propDepth > 0:
		if depth != c.propDepth+1 {
			return false
		}
		name = element.Name
	case element.Name == davQName("prop"), element.Name == davQName("include"):
		c.propDepth = depth
		return false
	case element.Name == davQName("property"):
		local, ok := attributeValue(element, "name")
		if !ok {
			return false
		}
		namespace, ok := attributeValue(element, "namespace")
		if !ok {
			namespace = namespaceDAV
		}
		name = xml.Name{Space: namespace, Local: local}
	default:
		return false
	}
	if c.names == nil {
		c.names = make(map[xml.Name]struct{})
	}
	c.names[name] = struct{}{}
	return len(c.names) > c.limit
}

// end leaves the DAV:prop or DAV:include scope when the element at its depth
// closes.
func (c *requestedPropertyCounter) end(depth int) {
	if depth == c.propDepth {
		c.propDepth = 0
	}
}

// tooShortToExceedPropertyLimit reports whether body cannot hold limit+1
// property elements whatever it names, which spares the common small request a
// second read.
func tooShortToExceedPropertyLimit(body []byte, limit int) bool {
	return limit >= math.MaxInt/minPropertyElementBytes-1 || len(body) < minPropertyElementBytes*(limit+1)
}

// propfindBodyExceedsPropertyLimit reports whether a PROPFIND body names more
// distinct properties than this server answers per resource. It reads the raw
// body for the reason checkReportBodyLimits does: the struct decode would
// otherwise pay for every name before the limit applied. A body it cannot
// tokenize is left to that decode, whose report of a malformed body is the
// more specific one.
func (h *DavServer) propfindBodyExceedsPropertyLimit(body []byte) bool {
	limit := h.requestedPropertyLimit()
	if tooShortToExceedPropertyLimit(body, limit) {
		return false
	}
	counter := requestedPropertyCounter{limit: limit}
	decoder := xml.NewDecoder(bytes.NewReader(body))
	decoder.Entity = xml.HTMLEntity
	depth := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		switch token := token.(type) {
		case xml.StartElement:
			depth++
			if counter.start(token, depth) {
				return true
			}
		case xml.EndElement:
			counter.end(depth)
			depth--
		}
	}
}

// propertyUpdateExceedsLimit reports whether a PROPPATCH, MKCALENDAR or
// extended MKCOL body carries more property instructions than the limit: the
// children of the DAV:prop of each DAV:set and DAV:remove below its root. Each
// is work of its own, so a name repeated counts every time, unlike in a
// PROPFIND. It reads the raw body, and leaves one it cannot tokenize to the
// decode, as propfindBodyExceedsPropertyLimit does.
func (h *DavServer) propertyUpdateExceedsLimit(ctx context.Context, body []byte) bool {
	limit := h.requestedPropertyLimit()
	if tooShortToExceedPropertyLimit(body, limit) {
		return false
	}
	// A property is an element of depth 4: root, instruction, DAV:prop,
	// property.
	const instructionDepth, propDepth, propertyDepth = 2, 3, 4
	decoder := xml.NewDecoder(contextReader{ctx: ctx, reader: bytes.NewReader(body)})
	decoder.Entity = xml.HTMLEntity
	depth, count := 0, 0
	inInstruction, inProp := false, false
	for {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		switch token := token.(type) {
		case xml.StartElement:
			depth++
			switch depth {
			case instructionDepth:
				inInstruction = token.Name == davQName("set") || token.Name == davQName("remove")
			case propDepth:
				inProp = inInstruction && token.Name == davQName("prop")
			case propertyDepth:
				if inProp {
					count++
				}
			}
			if count > limit {
				return true
			}
		case xml.EndElement:
			depth--
		}
	}
}

// refusePropertyUpdatePastLimit answers 413 to a property update whose body
// carries more property instructions than the limit, and reports whether it did.
func (h *DavServer) refusePropertyUpdatePastLimit(w http.ResponseWriter, r *http.Request, body []byte) bool {
	if !h.propertyUpdateExceedsLimit(r.Context(), body) {
		return false
	}
	h.logger().Trace("PropertyBody", "rejected %s %s: more than %d property instructions", r.Method, r.URL.Path, h.requestedPropertyLimit())
	http.Error(w, r.Method+" sets or removes too many properties", http.StatusRequestEntityTooLarge)
	return true
}
