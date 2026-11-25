package dav

import (
	"strings"
	"unicode/utf8"
)

// maxContentLineOctets is the RFC 5545 §3.1 line length, counted in octets and
// excluding the line break.
const maxContentLineOctets = 75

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

// writeFoldedContentLine writes one content line, folded per RFC 5545 §3.1: a
// CRLF followed by a single space, never inside a multi-octet UTF-8 sequence.
// The continuation's leading space counts toward the octet limit, so a
// continuation carries one octet less of its own content than the first line.
func writeFoldedContentLine(b *strings.Builder, line string) {
	writeFoldedLine(b, line, "\r\n")
}

// writeFoldedLine is writeFoldedContentLine for a line ending in newline, which
// also separates the line from each continuation: a rewritten line keeps the
// line ending of the object it is spliced into.
func writeFoldedLine(b *strings.Builder, line, newline string) {
	limit := maxContentLineOctets
	for len(line) > limit {
		cut := foldPoint(line, limit)
		b.WriteString(line[:cut])
		b.WriteString(newline)
		b.WriteByte(' ')
		line = line[cut:]
		limit = maxContentLineOctets - 1
	}
	b.WriteString(line)
	b.WriteString(newline)
}

// foldedLine is the content line line, ending in newline, folded as
// writeFoldedLine folds it.
func foldedLine(line, newline string) string {
	var b strings.Builder
	b.Grow(len(line) + len(newline) + (len(line)/(maxContentLineOctets-1))*(len(newline)+1))
	writeFoldedLine(&b, line, newline)
	return b.String()
}

// refoldedAtCharacters returns raw, an iCalendar or vCard body, with each
// fold that splits a multi-octet UTF-8 sequence moved back to the boundary
// before the character it splits. RFC 5545 §3.1 and RFC 6350 §3.2 have a
// reader unfold such a line to the characters it split, so its content is
// UTF-8, but its folded octets are not and cannot be stored as text. Every
// other line is kept as it is, as is a line that is not UTF-8 even unfolded,
// which the caller has already refused.
//
// Moving a fold lengthens the physical line after it, and both RFCs ask that
// a line not exceed 75 octets, so a line the move lengthens past that is
// folded again at character boundaries, and what its last fold leaves over is
// carried on into the next line in turn, or into a continuation of its own
// after the last. That adds physical lines, a few octets each. A body the
// additions would take past maxDAVBodyBytes, the CALDAV:max-resource-size and
// CARDDAV:max-resource-size it was held to, keeps only the moved folds, which
// change no length, longer lines included.
func refoldedAtCharacters(raw string) string {
	if utf8.ValidString(raw) {
		return raw
	}
	if refolded := foldsMovedOffCharacters(raw, true); int64(len(refolded)) <= maxDAVBodyBytes {
		return refolded
	}
	return foldsMovedOffCharacters(raw, false)
}

// foldsMovedOffCharacters is refoldedAtCharacters' body, the lines it
// lengthens folded again when withinLineLength.
func foldsMovedOffCharacters(raw string, withinLineLength bool) string {
	var b strings.Builder
	b.Grow(len(raw))
	for start := 0; start < len(raw); {
		end, next := logicalLineEnd(raw, start)
		span := raw[start:next]
		if unfolded, _ := unfoldedLine(raw[start:end]); utf8.ValidString(span) || !utf8.ValidString(unfolded) {
			b.WriteString(span)
		} else {
			writeFoldsAtCharacters(&b, raw[start:end], withinLineLength)
			b.WriteString(raw[end:next])
		}
		start = next
	}
	return b.String()
}

// writeFoldsAtCharacters writes folded, one content line's physical lines
// without the line break that ends the last, with the octets of a character
// a fold splits carried past that fold, behind the space or tab that marks the
// continuation. When withinLineLength, a continuation the carried octets
// lengthen past maxContentLineOctets is folded again at character boundaries,
// as refoldedAtCharacters describes.
func writeFoldsAtCharacters(b *strings.Builder, folded string, withinLineLength bool) {
	carried, foldBreak := "", "\r\n"
	for start := 0; ; {
		end, next := physicalLineEnd(folded, start)
		segment := folded[start:end]
		lengthened := start > 0 && carried != ""
		if start > 0 {
			segment = segment[:1] + carried + segment[1:]
		}
		last := next >= len(folded)
		if !last {
			foldBreak = folded[end:next]
		}
		if withinLineLength && lengthened {
			segment = writeFullContinuations(b, segment, foldBreak)
		}
		cut := len(segment) - incompleteUTF8Suffix(segment)
		b.WriteString(segment[:cut])
		carried = segment[cut:]
		if last {
			if carried != "" {
				b.WriteString(foldBreak)
				b.WriteByte(' ')
				b.WriteString(carried)
			}
			return
		}
		b.WriteString(foldBreak)
		start = next
	}
}

// writeFullContinuations writes the physical lines of maxContentLineOctets
// octets or fewer that line, a physical line, folds into at character
// boundaries, each followed by foldBreak and the space that marks the next
// continuation, and returns the rest of line after them, which fits in one.
func writeFullContinuations(b *strings.Builder, line, foldBreak string) string {
	limit := maxContentLineOctets
	for len(line) > limit {
		cut := foldPoint(line, limit)
		b.WriteString(line[:cut])
		b.WriteString(foldBreak)
		b.WriteByte(' ')
		line = line[cut:]
		limit = maxContentLineOctets - 1
	}
	return line
}

// incompleteUTF8Suffix is how many octets at the end of s begin a UTF-8
// sequence s ends before completing.
func incompleteUTF8Suffix(s string) int {
	for i := len(s) - 1; i >= 0 && i >= len(s)-utf8.UTFMax; i-- {
		if s[i]&0xC0 != 0x80 {
			if utf8.FullRuneInString(s[i:]) {
				return 0
			}
			return len(s) - i
		}
	}
	return 0
}

// unfoldedLine joins folded, one content line's physical lines without the
// line break that ends the last, removing each fold's line break and the one
// space or tab after it. foldBreak is the line break of its first fold, or
// "\r\n" when it has none.
func unfoldedLine(folded string) (unfolded, foldBreak string) {
	var b strings.Builder
	b.Grow(len(folded))
	for start := 0; ; {
		end, next := physicalLineEnd(folded, start)
		b.WriteString(folded[start:end])
		if foldBreak == "" && next > end {
			foldBreak = folded[end:next]
		}
		if next >= len(folded) {
			if foldBreak == "" {
				foldBreak = "\r\n"
			}
			return b.String(), foldBreak
		}
		start = next + 1
	}
}

// foldPoint is the largest offset at or below limit that does not fall inside a
// UTF-8 sequence. A continuation byte is 10xxxxxx, so backing up over those
// reaches the start of the character the limit landed in. Octets that are not
// valid UTF-8 at all can carry continuation bytes the whole way back; those
// fold at the limit, because splitting a sequence that is already malformed is
// better than making no progress.
func foldPoint(line string, limit int) int {
	cut := limit
	for cut > 0 && line[cut]&0xC0 == 0x80 {
		cut--
	}
	if cut == 0 {
		return limit
	}
	return cut
}
