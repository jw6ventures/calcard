package dav

import (
	"strings"
)

// derivedName follows the first FN or N a conversion wrote, so the one the
// target version requires can be derived from the other.
type derivedName struct {
	seen  bool
	line  vcardLine
	index int
}

func (d *derivedName) note(line vcardLine, index int) {
	if !d.seen {
		*d = derivedName{seen: true, line: line, index: index}
	}
}

// fill writes the derived value into the property the card has, when that one
// is empty, or adds the property when the card has none.
func (d *derivedName) fill(out []string, name, derived string) []string {
	switch {
	case !d.seen:
		return insertBeforeVCardEnd(out, name+":"+derived)
	case strings.TrimSpace(d.line.value) == "" && derived != "":
		d.line.value = derived
		out[d.index] = d.line.String()
	}
	return out
}

// structuredNameFromFormatted derives the N value RFC 2426 Section 3.1.2
// requires from the FN a vCard 4.0 card is guaranteed to carry.
//
// The last whitespace-separated word becomes the family name and the rest the
// given name, which is the reading that makes a converted card sort and display
// the way a 3.0 client expects. It is a guess about a name -- no split can be
// derived from FN with certainty -- so it is only ever made when the card has no
// N of its own, and never overwrites one.
//
// FN is one text value, so a semicolon or comma in it is part of a name and is
// escaped here rather than read as a component or list separator of N.
func structuredNameFromFormatted(formatted string) string {
	words := strings.Fields(escapeTextDelimiters(formatted))
	switch len(words) {
	case 0:
		return ";;;;"
	case 1:
		return words[0] + ";;;;"
	default:
		return words[len(words)-1] + ";" + strings.Join(words[:len(words)-1], " ") + ";;;"
	}
}

// escapeTextDelimiters escapes the semicolons and commas of a text value that
// are not already escaped.
func escapeTextDelimiters(value string) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		switch c := value[i]; c {
		case '\\':
			b.WriteByte(c)
			if i+1 < len(value) {
				i++
				b.WriteByte(value[i])
			}
		case ';', ',':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// formattedNameFromStructured derives the FN RFC 6350 Section 6.2.1 makes
// mandatory from the N components, read in the order a name is spoken rather
// than the order the property stores them. A component holding a list of names
// (RFC 6350 Section 6.2.2) is spoken as the names one after another.
func formattedNameFromStructured(structured string) string {
	components := splitVCardComponents(structured)
	component := func(i int) string {
		if i < len(components) {
			return spokenNames(components[i])
		}
		return ""
	}
	// prefix, given, additional, family, suffix
	ordered := []string{component(3), component(1), component(2), component(0), component(4)}
	spoken := make([]string, 0, len(ordered))
	for _, part := range ordered {
		if part != "" {
			spoken = append(spoken, part)
		}
	}
	return strings.Join(spoken, " ")
}

// spokenNames joins the elements of an N component's comma-separated list.
func spokenNames(component string) string {
	var names []string
	start := 0
	for i := 0; i <= len(component); i++ {
		switch {
		case i < len(component) && component[i] == '\\':
			i++
		case i == len(component) || component[i] == ',':
			if name := strings.TrimSpace(component[start:i]); name != "" {
				names = append(names, name)
			}
			start = i + 1
		}
	}
	return strings.Join(names, " ")
}

// splitVCardComponents splits a structured property value on its unescaped
// semicolons, leaving every escape sequence in the components untouched.
func splitVCardComponents(value string) []string {
	var components []string
	var current strings.Builder
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\\':
			current.WriteByte(value[i])
			if i+1 < len(value) {
				i++
				current.WriteByte(value[i])
			}
		case ';':
			components = append(components, current.String())
			current.Reset()
		default:
			current.WriteByte(value[i])
		}
	}
	return append(components, current.String())
}
