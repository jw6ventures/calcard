package ical

import "strings"

// MaxContentLineOctets is the RFC 5545 §3.1 (and RFC 6350 §3.2) line length,
// counted in octets and excluding the line break.
const MaxContentLineOctets = 75

// FoldPoint is the largest offset at or below limit that does not fall inside a
// UTF-8 sequence. A continuation byte is 10xxxxxx, so backing up over those
// reaches the start of the character the limit landed in. Octets that are not
// valid UTF-8 at all can carry continuation bytes the whole way back; those
// fold at the limit, because splitting a sequence that is already malformed is
// better than making no progress.
func FoldPoint(line string, limit int) int {
	cut := limit
	for cut > 0 && line[cut]&0xC0 == 0x80 {
		cut--
	}
	if cut == 0 {
		return limit
	}
	return cut
}

// FoldPrefix writes the physical lines of MaxContentLineOctets octets or fewer
// that line folds into at character boundaries, each followed by newline and
// the space that marks the next continuation, and returns the rest of line,
// which fits in one. The continuation's leading space counts toward the limit.
func FoldPrefix(b *strings.Builder, line, newline string) (rest string) {
	limit := MaxContentLineOctets
	for len(line) > limit {
		cut := FoldPoint(line, limit)
		b.WriteString(line[:cut])
		b.WriteString(newline)
		b.WriteByte(' ')
		line = line[cut:]
		limit = MaxContentLineOctets - 1
	}
	return line
}

// WriteFoldedLine writes one content line folded per RFC 5545 §3.1, ending in
// newline, which also separates the line from each continuation.
func WriteFoldedLine(b *strings.Builder, line, newline string) {
	rest := FoldPrefix(b, line, newline)
	b.WriteString(rest)
	b.WriteString(newline)
}
