package dav

import (
	"encoding/xml"
	"errors"
	"fmt"
	"slices"
)

// Bounds on the namespaces a property value may draw on. Each is far past any
// client's use, and holds the cost of resolving one name constant: without
// them a body can make every one of its elements pay for all its declarations.
const (
	maxXMLNamespaceBindings = 256
	// maxXMLNamespaceBytes bounds the namespace of a name inside a value. One
	// short prefix repeats it at no cost to the body.
	maxXMLNamespaceBytes = 1024
)

var (
	// errXMLValueTooLarge reports a value past what the server will expand or
	// resolve, as opposed to one that is malformed.
	errXMLValueTooLarge = errors.New("XML property value exceeds the server's limits")
	errInvalidXMLValue  = errors.New("XML property value cannot be stored")
)

type xmlNamespaceBinding struct {
	prefix string // "" for the default namespace
	uri    string
}

// xmlNamespaceScope tracks the namespace bindings in force while a document is
// read. Bindings are pushed as elements open and popped as they close.
type xmlNamespaceScope struct {
	bindings []scopedXMLBinding
	// current indexes the binding in force for each prefix; byURI the prefixed
	// bindings in force for each namespace, innermost last. Shadowed bindings
	// leave byURI, so that naming an element never has to step over them.
	current map[string]int
	byURI   map[string][]int
}

type scopedXMLBinding struct {
	xmlNamespaceBinding
	// shadows is the index of the binding this one hides, or -1.
	shadows int
}

func newXMLNamespaceScope() *xmlNamespaceScope {
	return &xmlNamespaceScope{current: map[string]int{}, byURI: map[string][]int{}}
}

func (s *xmlNamespaceScope) push(binding xmlNamespaceBinding) error {
	if len(s.bindings) >= maxXMLNamespaceBindings {
		return fmt.Errorf("%w: more than %d namespace declarations in scope", errXMLValueTooLarge, maxXMLNamespaceBindings)
	}
	index := len(s.bindings)
	shadows, ok := s.current[binding.prefix]
	if ok {
		s.unindex(shadows)
	} else {
		shadows = -1
	}
	s.bindings = append(s.bindings, scopedXMLBinding{xmlNamespaceBinding: binding, shadows: shadows})
	s.current[binding.prefix] = index
	s.index(index)
	return nil
}

// resolvable reports whether byURI holds binding while it is in force. The
// default namespace is looked up by itself, and one too long to name anything
// with is left out so that shadowing it repeatedly does not rehash it.
func (binding xmlNamespaceBinding) resolvable() bool {
	return binding.prefix != "" && len(binding.uri) <= maxXMLNamespaceBytes
}

func (s *xmlNamespaceScope) index(index int) {
	binding := s.bindings[index]
	if !binding.resolvable() {
		return
	}
	inForce := s.byURI[binding.uri]
	at, _ := slices.BinarySearch(inForce, index)
	s.byURI[binding.uri] = slices.Insert(inForce, at, index)
}

func (s *xmlNamespaceScope) unindex(index int) {
	binding := s.bindings[index]
	if !binding.resolvable() {
		return
	}
	inForce := s.byURI[binding.uri]
	if len(inForce) == 1 {
		delete(s.byURI, binding.uri)
		return
	}
	at, _ := slices.BinarySearch(inForce, index)
	s.byURI[binding.uri] = slices.Delete(inForce, at, at+1)
}

// pushDeclarations pushes the namespace declarations among attrs.
func (s *xmlNamespaceScope) pushDeclarations(attrs []xml.Attr) error {
	for _, attr := range attrs {
		if binding, ok := xmlnsBinding(attr); ok {
			if err := s.push(binding); err != nil {
				return err
			}
		}
	}
	return nil
}

// enter pushes the declarations of an element that encloses property values.
func (s *xmlNamespaceScope) enter(start xml.StartElement) error {
	attrs, err := checkedXMLAttributes(start.Attr, false)
	if err != nil {
		return err
	}
	return s.pushDeclarations(attrs)
}

// popTo drops every binding pushed since the scope held depth of them.
func (s *xmlNamespaceScope) popTo(depth int) {
	for len(s.bindings) > depth {
		index := len(s.bindings) - 1
		last := s.bindings[index]
		// A prefix one element declares twice leaves only the last in force,
		// and bindings are dropped last first, so index is in force here.
		s.unindex(index)
		s.bindings = s.bindings[:index]
		if last.shadows >= 0 {
			s.current[last.prefix] = last.shadows
			s.index(last.shadows)
		} else {
			delete(s.current, last.prefix)
		}
	}
}

func (s *xmlNamespaceScope) inForce(index int) bool {
	return s.current[s.bindings[index].prefix] == index
}

// defaultURI returns the default namespace in force, "" when there is none.
func (s *xmlNamespaceScope) defaultURI() string {
	if index, ok := s.current[""]; ok {
		return s.bindings[index].uri
	}
	return ""
}

// prefixFor returns the innermost prefix in force for uri. The default
// namespace is not a prefix; see defaultURI.
func (s *xmlNamespaceScope) prefixFor(uri string) (string, bool) {
	inForce := s.byURI[uri]
	if len(inForce) == 0 {
		return "", false
	}
	return s.bindings[inForce[len(inForce)-1]].prefix, true
}

// xmlnsBinding reads an xmlns attribute as the binding it declares.
// Decoder.Token leaves xmlns:d as {Space: "xmlns", Local: "d"} and a bare xmlns
// as {Local: "xmlns"}.
func xmlnsBinding(attr xml.Attr) (xmlNamespaceBinding, bool) {
	switch {
	case attr.Name.Space == "xmlns":
		return xmlNamespaceBinding{prefix: attr.Name.Local, uri: attr.Value}, true
	case attr.Name.Space == "" && attr.Name.Local == "xmlns":
		return xmlNamespaceBinding{uri: attr.Value}, true
	default:
		return xmlNamespaceBinding{}, false
	}
}

// checkedXMLAttributes returns the attributes of one element that a conforming
// parser accepts. encoding/xml enforces neither attribute uniqueness (XML 1.0
// Section 3.1, XML Namespaces Section 6.3) nor the reserved names (XML
// Namespaces Section 3), so its tokens cannot be written back unchecked.
//
// An offending attribute is an error, unless repair is set: then it is left
// out, except that a repeated declaration is kept, since the decoder resolved
// names against the last one.
func checkedXMLAttributes(attrs []xml.Attr, repair bool) ([]xml.Attr, error) {
	if len(attrs) == 0 {
		return nil, nil
	}
	checked := make([]xml.Attr, 0, len(attrs))
	seen := make(map[xml.Name]struct{}, len(attrs))
	for _, attr := range attrs {
		if len(attr.Name.Space) > maxXMLNamespaceBytes {
			return nil, fmt.Errorf("%w: attribute namespace is too long", errXMLValueTooLarge)
		}
		binding, declaration := xmlnsBinding(attr)
		_, repeated := seen[attr.Name]
		seen[attr.Name] = struct{}{}

		valid := validXMLNCName(attr.Name.Local) && !repeated
		if declaration {
			valid = validXMLDeclaration(binding) && (!repeated || repair)
		}
		if !valid {
			if repair {
				continue
			}
			return nil, fmt.Errorf("%w: invalid or repeated attribute %q", errInvalidXMLValue, attr.Name.Local)
		}
		// The xml prefix is bound without being declared.
		if declaration && binding.prefix == "xml" {
			continue
		}
		checked = append(checked, attr)
	}
	return checked, nil
}

// validXMLDeclaration reports whether XML Namespaces Sections 2.2 and 3 allow
// binding to be declared.
func validXMLDeclaration(binding xmlNamespaceBinding) bool {
	if binding.prefix == "xml" {
		return binding.uri == xmlLangNamespace
	}
	switch binding.uri {
	case xmlLangNamespace, xmlnsNamespace:
		return false
	case "xmlns":
		// Decoder.Token would report an attribute in this namespace exactly as
		// it reports a declaration.
		return false
	}
	if binding.prefix == "" {
		return true
	}
	return binding.prefix != "xmlns" && binding.uri != "" && validXMLNCName(binding.prefix)
}

// writableXMLName reports whether an element of this name can be written with
// its namespace declared as the default, as a dead property is. The decoder
// also accepts names such as ":a", and those in a reserved namespace.
func writableXMLName(name xml.Name) bool {
	return validXMLNCName(name.Local) && validXMLDeclaration(xmlNamespaceBinding{uri: name.Space})
}

// xmlnsNamespace is the namespace reserved for the "xmlns" prefix, which no
// document may declare.
const xmlnsNamespace = "http://www.w3.org/2000/xmlns/"
