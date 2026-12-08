package dav

import (
	"errors"
	"fmt"
	"iter"
	"sync"

	"github.com/jw6ventures/calcard/internal/ical"
)

// icalNode is one component of a parsed calendar object resource: the content
// lines it declares and the components nested inside it, both in document order.
type icalNode struct {
	name       string
	properties []icalProperty
	children   []*icalNode
	// root is set on the root of a parsed object only, and holds what is read
	// from the object as a whole.
	root *icalRoot
}

// icalRoot is what the root of a parsed object holds beside its components.
// Nothing else in a tree changes once it is parsed, so a tree may be read
// concurrently.
type icalRoot struct {
	// zones are the zones the object's VTIMEZONEs define, read once on first
	// use by submittedZones.
	zonesOnce sync.Once
	zones     *submittedZones
	// requestWork is the request-wide budget the reading of the zones draws
	// on, if any. It is set before the tree is first read.
	requestWork *ical.RequestWork
}

func (n *icalNode) count(name string) int {
	total := 0
	for _, property := range n.properties {
		if property.name == name {
			total++
		}
	}
	return total
}

func (n *icalNode) first(name string) (icalProperty, bool) {
	return firstNamedProperty(n.properties, name)
}

func (n *icalNode) value(name string) string {
	property, _ := n.first(name)
	return property.value
}

func (n *icalNode) childCount(name string) int {
	total := 0
	for _, child := range n.children {
		if child.name == name {
			total++
		}
	}
	return total
}

func isObservance(name string) bool { return name == "STANDARD" || name == "DAYLIGHT" }

func isTimezoneComponent(name string) bool { return name == "VTIMEZONE" || isObservance(name) }

// timezones yields n's VTIMEZONE children in document order.
func (n *icalNode) timezones() iter.Seq[*icalNode] {
	return func(yield func(*icalNode) bool) {
		for _, child := range n.children {
			if child.name == "VTIMEZONE" && !yield(child) {
				return
			}
		}
	}
}

// parseICalendarObject reads raw into the component tree beneath its VCALENDAR
// root. Structure is not forgiven: RFC 4791 §5.3.2.1 makes a PUT whose body is
// not valid for its media type a precondition failure, so a line that is not a
// content line, or a BEGIN and END that do not pair up, is an error here rather
// than something to skip past. What calendar applications write inside sound
// structure is read: a property after a sub-component belongs to the enclosing
// component, as the recurrence expansion's own line reader also takes it, and
// parameters are read as parseICalProperty describes.
func parseICalendarObject(raw string) (*icalNode, error) {
	return parseICalendarTree(ical.UnfoldLines(raw), readSubmitted)
}

// parseStoredICalendarObject reads a calendar object resource the store already
// holds, for a report to match, project or derive free-busy time from. The
// store may hold objects whose only guarantee is balanced BEGIN and END lines,
// and those are resources GET and sync-collection list like any other. A
// report that could not read one would answer as though the resource held
// nothing -- calendar-query would leave it out of the result a sync client
// reconciles its local copies against, and free-busy would publish its time as
// free -- so on top of what parseICalendarObject reads, this reads past every
// defect it can recover from:
//   - a control character is read as written, a parameter without a valid
//     name or an "=" is left out, and a repeated parameter keeps its first
//     value whatever the repeats say;
//   - a line that is not a content line at all is skipped;
//   - an END closes the innermost open component of that name and everything
//     opened inside it, an END naming no open component is skipped, and
//     components still open when the object ends are closed there;
//   - a further VCALENDAR, whether after the first or nested inside it,
//     continues the first, and content outside any VCALENDAR is skipped.
//
// It fails only when there is no VCALENDAR to read. On a well-formed object it
// builds the tree parseICalendarObject does.
func parseStoredICalendarObject(raw string) (*icalNode, error) {
	return parseICalendarTree(ical.UnfoldLines(raw), readStored)
}

// parseICalendarTree reads lines as parseICalendarObject does, or, for
// readStored, as parseStoredICalendarObject does. Each content line is read as
// readICalProperty reads it.
func parseICalendarTree(lines []string, reading icalReading) (*icalNode, error) {
	stored := reading == readStored
	return ical.ReadComponents(lines, !stored,
		func(parent *icalNode, name string) (*icalNode, error) {
			if !stored && !validICalendarToken(name) {
				return nil, fmt.Errorf("invalid component name %q", name)
			}
			node := &icalNode{name: name}
			if parent == nil {
				node.root = &icalRoot{}
			} else {
				parent.children = append(parent.children, node)
			}
			return node, nil
		},
		func(node *icalNode, line string) error {
			property, ok := readICalProperty(line, reading)
			if !ok {
				if stored {
					return nil
				}
				return errors.New("malformed content line")
			}
			node.properties = append(node.properties, property)
			return nil
		})
}

// walkICalNodes visits node and its descendants in document order (pre-order)
// and stops as soon as visit returns true, reporting whether it did.
func walkICalNodes(node *icalNode, visit func(*icalNode) bool) bool {
	if visit(node) {
		return true
	}
	for _, child := range node.children {
		if walkICalNodes(child, visit) {
			return true
		}
	}
	return false
}
