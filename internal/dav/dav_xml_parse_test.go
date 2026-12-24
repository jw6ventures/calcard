package dav

// Namespace-aware assertion helpers for the DAV compliance suites.
//
// The response models in xml_multistatus.go carry marshal-only tags such as
// `xml:"d:multistatus"`, where the prefix is part of the local name, so they
// cannot be unmarshalled namespace-aware. Compliance tests decode the wire
// bytes into a generic namespace-resolved element tree instead, then retype
// that tree into the models below after checking it against the RFC content
// models. Assertions therefore compare resolved QNames and are indifferent to
// the prefix the server chooses.
//
// Struct-tag unmarshalling is deliberately not used for any of this. Given
// `xml:"DAV: propstat"` fields, encoding/xml silently discards a child no
// field matches and lets a repeated child overwrite the earlier one, so a
// document carrying two DAV:prop elements under one DAV:propstat, or a bogus
// element beside them, would decode exactly like a conforming one and pass
// assertions advertised as exact. checkChildModel is what rejects those.
//
// The content models are sequences, so checkChildModel checks sibling order
// too, and rejects character data inside the element-only containers. Both are
// normative: RFC 6578 §6.4 restates DAV:multistatus as
// (response*, responsedescription?, sync-token?), fixing where the sync token
// sits, and a DAV:propstat whose status precedes its prop is malformed however
// readable it is.
//
// Namespaces are resolved here rather than by encoding/xml, over RawToken, so
// that a prefix nothing binds is reported instead of being carried through as
// though it were a namespace name. See parseElement and namespaceScope.
import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"sort"
	"strings"
	"testing"
)

const (
	nsDAV            = "DAV:"
	nsCalDAV         = "urn:ietf:params:xml:ns:caldav"
	nsCardDAV        = "urn:ietf:params:xml:ns:carddav"
	nsCalendarServer = "http://calendarserver.org/ns/"
	nsAppleICal      = "http://apple.com/ns/ical/"
)

// qn builds a namespace-qualified element name. An empty space matches an
// element serialized without a namespace, which is how a dead property stored
// with no namespace is written.
func qn(space, local string) xml.Name { return xml.Name{Space: space, Local: local} }

func davQN(local string) xml.Name { return qn(nsDAV, local) }

func calQN(local string) xml.Name { return qn(nsCalDAV, local) }

// davElement is a namespace-resolved XML subtree. DAV property values are
// arbitrary XML, so assertions need the whole tree rather than a typed struct.
type davElement struct {
	Name     xml.Name
	Attr     []xml.Attr
	Text     string
	Children []davElement
}

// parseElement reads one element and its subtree from d, which must be
// positioned just after start, resolving names against the namespace scope its
// ancestors establish.
//
// Tokens are read with RawToken rather than Token. Token resolves prefixes
// itself and, for a prefix nothing binds, leaves the bare prefix in Name.Space,
// which is then indistinguishable from a namespace whose URI is that same
// string: under Token a document declaring xmlns:x="d" makes an undeclared
// d:displayname look resolved. RawToken keeps the prefix, so resolving it here
// against a prefix-to-URI map reports the unbound prefix as the serialization
// defect it is. RawToken does not check that an end tag matches its start tag
// either, so this does.
func parseElement(d *xml.Decoder, start xml.StartElement, inherited namespaceScope) (davElement, error) {
	if err := checkAttributesAreUnique(start); err != nil {
		return davElement{}, err
	}
	if err := checkNamesAreQNames(start); err != nil {
		return davElement{}, err
	}
	scope, err := inherited.extend(start.Attr)
	if err != nil {
		return davElement{}, err
	}
	name, err := scope.resolveElement(start.Name)
	if err != nil {
		return davElement{}, err
	}

	el := davElement{Name: name}
	seenAttr := make(map[xml.Name]struct{}, len(start.Attr))
	for _, a := range start.Attr {
		// A namespace declaration is markup rather than an attribute of the
		// element, and the scope now carries what it said.
		if _, isDeclaration := namespaceDeclaration(a); isDeclaration {
			continue
		}
		resolved, err := scope.resolveAttr(a.Name)
		if err != nil {
			return davElement{}, err
		}
		if _, repeated := seenAttr[resolved]; repeated {
			return davElement{}, fmt.Errorf("<%s> carries the attribute %s twice under different prefixes (XML Namespaces §6.3)",
				rawQName(start.Name), qnString(resolved))
		}
		seenAttr[resolved] = struct{}{}
		el.Attr = append(el.Attr, xml.Attr{Name: resolved, Value: a.Value})
	}

	var text strings.Builder
	for {
		tok, err := d.RawToken()
		if errors.Is(err, io.EOF) {
			return davElement{}, fmt.Errorf("<%s> is never closed", rawQName(start.Name))
		}
		if err != nil {
			return davElement{}, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			child, err := parseElement(d, t, scope)
			if err != nil {
				return davElement{}, err
			}
			el.Children = append(el.Children, child)
		case xml.CharData:
			text.Write(t)
		case xml.ProcInst:
			if strings.EqualFold(t.Target, "xml") {
				return davElement{}, fmt.Errorf("<%s> contains an XML declaration (XML §2.6 PITarget)", rawQName(start.Name))
			}
		case xml.Directive:
			return davElement{}, fmt.Errorf("<%s> contains the declaration <!%s>, which no element may (XML §3.1 content)", rawQName(start.Name), t)
		case xml.Comment:
			if !wellFormedXMLCharData(string(t)) {
				return davElement{}, fmt.Errorf("<%s> contains a comment with a character XML excludes (XML §2.2 Char)", rawQName(start.Name))
			}
		case xml.EndElement:
			if t.Name != start.Name {
				return davElement{}, fmt.Errorf("</%s> closes <%s>", rawQName(t.Name), rawQName(start.Name))
			}
			el.Text = text.String()
			return el, nil
		}
	}
}

// rawQName renders a name as it was written, for reporting a prefix that could
// not be resolved into a QName.
func rawQName(name xml.Name) string {
	if name.Space == "" {
		return name.Local
	}
	return name.Space + ":" + name.Local
}

// Value is the trimmed character data, which is what property-value assertions
// compare against.
func (e davElement) Value() string { return strings.TrimSpace(e.Text) }

// scalarText returns the direct character data of an element whose content
// model is text-only. Reading Text without checking Children would make
// `<DAV:status>HTTP/1.1 200 OK<DAV:x/></DAV:status>` indistinguishable from a
// conforming status line to every assertion built on it.
func scalarText(e davElement) (string, error) {
	if len(e.Children) != 0 {
		return "", fmt.Errorf("%s carries element children %s, want character data only",
			qnString(e.Name), qnList(e.childNames()))
	}
	return e.Text, nil
}

func (e davElement) childNames() []xml.Name {
	names := make([]xml.Name, 0, len(e.Children))
	for _, child := range e.Children {
		names = append(names, child.Name)
	}
	return names
}

func (e davElement) child(t *testing.T, name xml.Name) davElement {
	t.Helper()
	for _, child := range e.Children {
		if child.Name == name {
			return child
		}
	}
	t.Fatalf("%s has no child %s; children: %s", qnString(e.Name), qnString(name), qnList(e.childNames()))
	return davElement{}
}

// attr returns an unqualified attribute by name. Every attribute these
// assertions read — CALDAV:comp@name, DAV:time-range@start — is declared
// unqualified, so a prefixed x:name names a different attribute and must not
// answer the lookup.
func (e davElement) attr(local string) string {
	for _, a := range e.Attr {
		if a.Name.Space == "" && a.Name.Local == local {
			return a.Value
		}
	}
	return ""
}

func qnString(name xml.Name) string {
	if name.Space == "" {
		return name.Local
	}
	return "{" + name.Space + "}" + name.Local
}

// qnList renders a set of QNames. It sorts, so the caller's order carries no
// meaning and two sets compare equal however they were built.
func qnList(names []xml.Name) string {
	if len(names) == 0 {
		return "(none)"
	}
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = qnString(name)
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

// qnSequence renders QNames in the given order, for reporting a content model
// whose order is the thing being violated.
func qnSequence(names []xml.Name) string {
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = qnString(name)
	}
	return strings.Join(out, ", ")
}

// xmlNamespaceURI is the namespace the "xml" prefix is bound to by the XML
// Namespaces specification itself, so a document never declares it.
const xmlNamespaceURI = "http://www.w3.org/XML/1998/namespace"

// namespaceScope is the prefix-to-URI mapping in force at one point in the
// document. Namespace names and prefixes are kept apart because they are
// different things that happen to be strings: a document is free to declare
// xmlns:x="d", and pooling the two would then let that declaration answer for
// an unbound d: prefix somewhere else.
//
// The default declaration is held separately from the prefixes because XML
// Namespaces §6.2 applies it to element names only. An unprefixed attribute is
// in no namespace at all, whatever default is in force.
type namespaceScope struct {
	prefixes  map[string]string
	byDefault string
}

// rootNamespaceScope is the scope outside the document element. XML Namespaces
// §3 binds the "xml" prefix by specification, so no document declares it.
func rootNamespaceScope() namespaceScope {
	return namespaceScope{prefixes: map[string]string{"xml": xmlNamespaceURI}}
}

// extend returns the scope in force inside an element carrying attrs. Scope is
// lexical (XML Namespaces §6.1): a declaration binds the element carrying it
// and that element's descendants, and nothing else, so the inherited map is
// copied rather than written through.
func (s namespaceScope) extend(attrs []xml.Attr) (namespaceScope, error) {
	extended, cloned := s, false
	for _, a := range attrs {
		prefix, isDeclaration := namespaceDeclaration(a)
		if !isDeclaration {
			continue
		}
		switch {
		case prefix == "xmlns":
			return s, fmt.Errorf(`the "xmlns" prefix is reserved and cannot be declared (XML Namespaces §3)`)
		case prefix == "xml" && a.Value != xmlNamespaceURI:
			return s, fmt.Errorf(`the "xml" prefix is bound to %s and cannot be rebound to %q (XML Namespaces §3)`,
				xmlNamespaceURI, a.Value)
		// XML Namespaces §3 reserves that namespace for the "xml" prefix alone:
		// no other prefix may be bound to it and it may not be declared as the
		// default namespace. Resolved names alone cannot tell xml:lang from
		// another prefix bound to the same namespace, so without this a response
		// spelling a property's language attribute the second way would satisfy
		// every xml:lang assertion in the suite while a conformant parser
		// rejected the declaration.
		case prefix != "xml" && a.Value == xmlNamespaceURI:
			return s, fmt.Errorf("%s binds %s, which is reserved for the \"xml\" prefix (XML Namespaces §3)",
				declarationSpelling(prefix), xmlNamespaceURI)
		case prefix != "" && a.Value == "":
			return s, fmt.Errorf("xmlns:%s is empty; only the default namespace may be undeclared (XML Namespaces §2)", prefix)
		case prefix == "":
			extended.byDefault = a.Value
			continue
		}
		if !cloned {
			extended.prefixes, cloned = maps.Clone(s.prefixes), true
		}
		extended.prefixes[prefix] = a.Value
	}
	return extended, nil
}

// declarationSpelling renders a namespace declaration as it was written, for
// reporting the one that is at fault.
func declarationSpelling(prefix string) string {
	if prefix == "" {
		return "xmlns"
	}
	return "xmlns:" + prefix
}

// checkAttributesAreUnique enforces the Unique Att Spec well-formedness
// constraint (XML §3.1): no start tag may carry the same attribute name twice.
// encoding/xml enforces nothing of the kind — RawToken hands back both copies
// and Token silently keeps both — so a response that re-emitted a stored
// namespaced property with its xmlns declaration written twice would decode
// here as though it were conforming, while every libxml2- or expat-based DAV
// client rejects the whole body with "Attribute xmlns redefined". The QName as
// written is what must be unique, so this compares the spelling rather than the
// resolved name; parseElement checks the resolved names separately.
func checkAttributesAreUnique(start xml.StartElement) error {
	seen := make(map[string]struct{}, len(start.Attr))
	for _, a := range start.Attr {
		written := rawQName(a.Name)
		if _, repeated := seen[written]; repeated {
			return fmt.Errorf("<%s> carries the attribute %q twice (XML §3.1 Unique Att Spec)",
				rawQName(start.Name), written)
		}
		seen[written] = struct{}{}
	}
	return nil
}

// checkNamesAreQNames requires the element's and attributes' names to be QNames
// (XML Namespaces §4). encoding/xml passes ":a", "a:" and "a:1b" through.
func checkNamesAreQNames(start xml.StartElement) error {
	names := []xml.Name{start.Name}
	for _, a := range start.Attr {
		names = append(names, a.Name)
	}
	for _, name := range names {
		if !validXMLNCName(name.Local) || name.Space != "" && !validXMLNCName(name.Space) {
			return fmt.Errorf("<%s> carries the name %q, which is not a QName (XML Namespaces §4)", rawQName(start.Name), rawQName(name))
		}
	}
	return nil
}

// namespaceDeclaration reports whether a declares a namespace and, if so, which
// prefix it binds — the empty string for the default declaration. RawToken
// splits a qualified name on its colon without translating it, so xmlns:d
// arrives as {Space: "xmlns", Local: "d"} and a bare xmlns as {Local: "xmlns"}.
func namespaceDeclaration(a xml.Attr) (string, bool) {
	switch {
	case a.Name.Space == "xmlns":
		return a.Name.Local, true
	case a.Name.Space == "" && a.Name.Local == "xmlns":
		return "", true
	}
	return "", false
}

// resolveElement resolves an element's QName, giving an unprefixed name the
// default namespace in force.
func (s namespaceScope) resolveElement(name xml.Name) (xml.Name, error) {
	if name.Space == "" {
		return xml.Name{Space: s.byDefault, Local: name.Local}, nil
	}
	return s.resolvePrefixed(name)
}

// resolveAttr resolves an attribute's QName. XML Namespaces §6.2: the default
// declaration never applies to an attribute, so an unprefixed attribute name
// stays in no namespace — which is what the CALDAV:comp@name and
// CALDAV:time-range@start lookups depend on.
func (s namespaceScope) resolveAttr(name xml.Name) (xml.Name, error) {
	if name.Space == "" {
		return xml.Name{Local: name.Local}, nil
	}
	return s.resolvePrefixed(name)
}

func (s namespaceScope) resolvePrefixed(name xml.Name) (xml.Name, error) {
	uri, bound := s.prefixes[name.Space]
	if !bound {
		return xml.Name{}, fmt.Errorf("%s has an unresolved namespace prefix %q: no xmlns declaration in scope binds it",
			rawQName(name), name.Space)
	}
	return xml.Name{Space: uri, Local: name.Local}, nil
}

// unbounded is the upper bound of a childBound that admits any number.
const unbounded = -1

// childBound is one entry of an element's content model: a QName it admits and
// the number of times that name may appear.
type childBound struct {
	name xml.Name
	min  int
	max  int
}

func bound(name xml.Name, min, max int) childBound { return childBound{name: name, min: min, max: max} }

func boundNames(bounds []childBound) []xml.Name {
	names := make([]xml.Name, len(bounds))
	for i, b := range bounds {
		names[i] = b.name
	}
	return names
}

func (b childBound) rangeString() string {
	switch {
	case b.max == unbounded:
		return fmt.Sprintf("at least %d", b.min)
	case b.min == b.max:
		return fmt.Sprintf("exactly %d", b.min)
	default:
		return fmt.Sprintf("between %d and %d", b.min, b.max)
	}
}

// checkChildModel reports an error unless el matches the content model its
// bounds spell: every child is named by some bound, every bound's occurrence
// count falls within its range, and the children appear in the order the
// bounds are listed. Callers pass their bounds in the order the RFC declares
// them, because these models are sequences rather than sets.
//
// Every model expressed this way is element-only, so character data between
// the children is insignificant whitespace at best and a serialization defect
// at worst.
func checkChildModel(el davElement, bounds ...childBound) error {
	if text := strings.TrimSpace(el.Text); text != "" {
		return fmt.Errorf("%s carries character data %q; its content model admits only the elements %s",
			qnString(el.Name), text, qnList(boundNames(bounds)))
	}
	order := make(map[xml.Name]int, len(bounds))
	for i, b := range bounds {
		order[b.name] = i
	}
	counts := make(map[xml.Name]int, len(bounds))
	previous := -1
	var previousName xml.Name
	for _, child := range el.Children {
		position, admitted := order[child.Name]
		if !admitted {
			return fmt.Errorf("%s child %s is outside its content model, which admits %s",
				qnString(el.Name), qnString(child.Name), qnList(boundNames(bounds)))
		}
		if position < previous {
			return fmt.Errorf("%s child %s follows %s, but its content model sequences them the other way round: %s",
				qnString(el.Name), qnString(child.Name), qnString(previousName), qnSequence(boundNames(bounds)))
		}
		previous, previousName = position, child.Name
		counts[child.Name]++
	}
	for _, b := range bounds {
		if n := counts[b.name]; n < b.min || (b.max != unbounded && n > b.max) {
			return fmt.Errorf("%s carries %d %s children, want %s",
				qnString(el.Name), n, qnString(b.name), b.rangeString())
		}
	}
	return nil
}

// parseDAVDocument decodes a complete XML document into one namespace-resolved
// element tree. encoding/xml's Decode stops at the document element's end tag,
// so a second root element or trailing character data is accepted silently;
// XML well-formedness admits neither, and a body carrying either is a
// serialization defect rather than something to read past.
//
// Decoder.Entity is left empty on purpose, so only the five entities XML
// predefines resolve. Installing xml.HTMLEntity would make an undeclared
// &nbsp; — which no DTD-less DAV body may carry — decode as though the server
// had emitted something well-formed.
func parseDAVDocument(data []byte) (davElement, error) {
	decoder := xml.NewDecoder(bytes.NewReader(data))
	var (
		root  davElement
		found bool
	)
	for {
		tok, err := decoder.RawToken()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return davElement{}, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if found {
				return davElement{}, fmt.Errorf("document carries a second root element %s", rawQName(t.Name))
			}
			el, err := parseElement(decoder, t, rootNamespaceScope())
			if err != nil {
				return davElement{}, fmt.Errorf("decode %s: %w", rawQName(t.Name), err)
			}
			root, found = el, true
		case xml.CharData:
			if text := strings.TrimSpace(string(t)); text != "" {
				return davElement{}, fmt.Errorf("document carries character data %q outside its root element", text)
			}
		case xml.EndElement:
			return davElement{}, fmt.Errorf("</%s> closes nothing", rawQName(t.Name))
		}
	}
	if !found {
		return davElement{}, errors.New("document carries no root element")
	}
	return root, nil
}

// parseRootElement decodes a document and requires its root to be want.
func parseRootElement(data []byte, want xml.Name) (davElement, error) {
	root, err := parseDAVDocument(data)
	if err != nil {
		return davElement{}, err
	}
	if root.Name != want {
		return davElement{}, fmt.Errorf("root element = %s, want %s", qnString(root.Name), qnString(want))
	}
	return root, nil
}

func childNames(el davElement) []xml.Name {
	names := make([]xml.Name, 0, len(el.Children))
	for _, child := range el.Children {
		names = append(names, child.Name)
	}
	return names
}
