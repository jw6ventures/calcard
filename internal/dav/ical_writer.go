package dav

import (
	"strings"
)

// writeICalendarObject serializes a parsed calendar object back to RFC 5545
// content lines. It is the counterpart of parseICalendarObject, so everything
// that survives the parse survives the round trip: icalProperty.keyPart keeps
// the property name and its parameters exactly as they were written, and the
// value is emitted without re-escaping. The parse itself normalizes line
// endings, fold points and the case of component names, and those do not come
// back.
func writeICalendarObject(node *icalNode) string {
	if node == nil {
		return ""
	}
	var b strings.Builder
	writeICalendarNode(&b, node)
	return b.String()
}

func writeICalendarNode(b *strings.Builder, node *icalNode) {
	writeFoldedContentLine(b, "BEGIN:"+node.name)
	for _, property := range node.properties {
		writeFoldedContentLine(b, property.keyPart+":"+property.value)
	}
	for _, child := range node.children {
		writeICalendarNode(b, child)
	}
	writeFoldedContentLine(b, "END:"+node.name)
}
