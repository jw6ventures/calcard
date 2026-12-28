package dav

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
)

// rawXMLValue is a stored property value, written as the property's content.
type rawXMLValue string

func (r rawXMLValue) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	content, err := replayXMLFragment(string(r), start.Name.Space)
	if err != nil {
		// Only a row stored before values were checked gets here. It answers
		// empty: one bad value must not fail every resource in the response.
		content = ""
	}
	return enc.EncodeElement(struct {
		Content string `xml:",innerxml"`
	}{content}, start)
}

// deadPropertyValue is a stored dead property's value with the xml:lang it was
// set in, which RFC 4918 §4.3 requires on the property element.
type deadPropertyValue struct {
	innerXML rawXMLValue
	lang     string
}

func (v deadPropertyValue) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	return v.innerXML.MarshalXML(enc, withLangAttr(start, v.lang))
}

// deadXMLProperty is property as a response carries it.
func deadXMLProperty(property store.DeadProperty) XMLProperty {
	return XMLProperty{
		Name:  xml.Name{Space: property.NamespaceURI, Local: property.LocalName},
		Value: deadPropertyValue{innerXML: rawXMLValue(property.InnerXML), lang: property.Lang},
	}
}

// replayXMLFragment re-serializes a stored fragment for insertion where
// enclosingNS is the default namespace. It leaves out what no conforming
// parser accepts, and fails for a fragment that cannot be repaired that way.
func replayXMLFragment(stored, enclosingNS string) (string, error) {
	dec := xml.NewDecoder(strings.NewReader("<dead-property>" + stored + "</dead-property>"))
	if _, err := dec.Token(); err != nil {
		return "", err
	}
	fragment := newXMLFragmentWriter(newXMLNamespaceScope(), math.MaxInt)
	fragment.enclosingNS = enclosingNS
	fragment.repair = true
	for {
		token, err := dec.Token()
		if err != nil {
			return "", err
		}
		if _, ok := token.(xml.EndElement); ok && fragment.atTopLevel() {
			break
		}
		if err := fragment.writeToken(token); err != nil {
			return "", err
		}
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return "", errInvalidXMLValue
	}
	return fragment.finish()
}

// xmlFragmentWriter re-serializes decoded XML tokens, keeping the prefixes and
// namespace declarations they were written with (RFC 4918 Section 4.3: QName
// content such as xs:dateTime depends on them).
//
// Decoder.Token resolves names but drops their prefixes, and keeps xmlns
// attributes in Attr; handing those tokens straight to Encoder.EncodeToken
// writes each declaration twice, which libxml2- and expat-based clients reject.
// The writer tracks the declarations itself instead, recovers each name's
// prefix from the bindings in scope, and spells names as prefixed local names,
// which encoding/xml writes verbatim.
//
// The fragment is read back without its ancestors, so each top-level element
// also declares the inherited bindings its subtree uses. Which those are is
// known only once the element closes, so it is written to element first and its
// declarations are spliced into the start tag on the way to out.
type xmlFragmentWriter struct {
	scope *xmlNamespaceScope
	// inherited is how many of the scope's bindings the fragment's ancestors
	// declared, and used the indexes of those the open top-level element uses.
	inherited int
	used      map[int]struct{}

	// enclosingNS is the default namespace in force where the fragment is
	// inserted.
	enclosingNS string
	// repair leaves out what cannot be written, and declares a prefix the
	// fragment does not, where a value being captured is refused.
	repair bool
	// limit bounds the octets written.
	limit int

	out     strings.Builder
	element bytes.Buffer
	enc     *xml.Encoder
	open    []openXMLElement
	// generated counts the prefixes made up for unbound attribute namespaces.
	generated int
}

type openXMLElement struct {
	name       string
	scopeDepth int
}

// newXMLFragmentWriter returns a writer of a fragment whose ancestors declared
// the bindings scope holds, refusing to write more than limit octets.
func newXMLFragmentWriter(scope *xmlNamespaceScope, limit int) *xmlFragmentWriter {
	w := &xmlFragmentWriter{scope: scope, inherited: len(scope.bindings), used: map[int]struct{}{}, limit: limit}
	w.enc = xml.NewEncoder(&w.element)
	return w
}

func (w *xmlFragmentWriter) atTopLevel() bool { return len(w.open) == 0 }

// finish returns the fragment written.
func (w *xmlFragmentWriter) finish() (string, error) {
	if err := w.moveContent(); err != nil {
		return "", err
	}
	return w.out.String(), nil
}

func (w *xmlFragmentWriter) writeToken(token xml.Token) error {
	var err error
	switch token := token.(type) {
	case xml.StartElement:
		err = w.writeStart(token)
	case xml.EndElement:
		err = w.writeEnd()
	case xml.CharData:
		w.useContentPrefixes(string(token))
		err = w.enc.EncodeToken(token)
	case xml.Comment:
		// The decoder checks the characters of text but not of comments.
		if wellFormedXMLCharData(string(token)) {
			err = w.enc.EncodeToken(token)
		} else if !w.repair {
			err = fmt.Errorf("%w: invalid character in comment", errInvalidXMLValue)
		}
	default:
		// An XML declaration or a DOCTYPE is not well-formed inside an
		// element, and other processing instructions are not data to keep.
		if !w.repair {
			err = fmt.Errorf("%w: processing instruction or directive", errInvalidXMLValue)
		}
	}
	if err != nil {
		return err
	}
	return w.checkSize(0)
}

func (w *xmlFragmentWriter) checkSize(more int) error {
	if w.out.Len()+w.element.Len() > w.limit-more {
		return fmt.Errorf("%w: more than %d octets", errXMLValueTooLarge, w.limit)
	}
	return nil
}

func (w *xmlFragmentWriter) writeStart(start xml.StartElement) error {
	topLevel := w.atTopLevel()
	if topLevel {
		if err := w.moveContent(); err != nil {
			return err
		}
	}
	attrs, err := checkedXMLAttributes(start.Attr, w.repair)
	if err != nil {
		return err
	}
	scopeDepth := len(w.scope.bindings)
	if err := w.scope.pushDeclarations(attrs); err != nil {
		return err
	}
	name, err := w.elementName(start.Name)
	if err != nil {
		return err
	}
	attrs, err = w.writtenAttributes(attrs)
	if err != nil {
		return err
	}
	// Naming the element and its attributes may have declared more prefixes,
	// so the declarations are collected last.
	attrs = append(w.ownDeclarations(scopeDepth, topLevel), attrs...)
	w.open = append(w.open, openXMLElement{name: name, scopeDepth: scopeDepth})
	return w.enc.EncodeToken(xml.StartElement{Name: xml.Name{Local: name}, Attr: attrs})
}

func (w *xmlFragmentWriter) writeEnd() error {
	if w.atTopLevel() {
		return fmt.Errorf("%w: unexpected end element", errInvalidXMLValue)
	}
	element := w.open[len(w.open)-1]
	w.open = w.open[:len(w.open)-1]
	w.scope.popTo(element.scopeDepth)
	if err := w.enc.EncodeToken(xml.EndElement{Name: xml.Name{Local: element.name}}); err != nil {
		return err
	}
	if !w.atTopLevel() {
		return nil
	}
	return w.closeTopLevel(element.name)
}

// closeTopLevel moves the top-level element just written to out, declaring the
// inherited bindings it used in its start tag.
func (w *xmlFragmentWriter) closeTopLevel(name string) error {
	if err := w.enc.Flush(); err != nil {
		return err
	}
	nameEnd := len("<") + len(name)
	w.out.Write(w.element.Bytes()[:nameEnd])
	for _, index := range slices.Sorted(maps.Keys(w.used)) {
		declaration := declarationAttr(w.scope.bindings[index].xmlNamespaceBinding)
		if err := w.checkSize(len(declaration.Value)); err != nil {
			return err
		}
		w.out.WriteString(" " + declaration.Name.Local + `="`)
		if err := xml.EscapeText(&w.out, []byte(declaration.Value)); err != nil {
			return err
		}
		w.out.WriteString(`"`)
	}
	w.out.Write(w.element.Bytes()[nameEnd:])
	w.element.Reset()
	clear(w.used)
	return nil
}

// moveContent moves text and comments written between top-level elements to
// out.
func (w *xmlFragmentWriter) moveContent() error {
	if err := w.enc.Flush(); err != nil {
		return err
	}
	w.out.Write(w.element.Bytes())
	w.element.Reset()
	// A name in top-level text has no element of the fragment to declare it.
	clear(w.used)
	return w.checkSize(0)
}

// ownDeclarations returns the declarations made since the scope held depth
// bindings, once per prefix.
func (w *xmlFragmentWriter) ownDeclarations(depth int, topLevel bool) []xml.Attr {
	var attrs []xml.Attr
	declaresDefault := false
	for index := depth; index < len(w.scope.bindings); index++ {
		binding := w.scope.bindings[index].xmlNamespaceBinding
		if !w.scope.inForce(index) {
			continue
		}
		if binding.prefix == "" {
			declaresDefault = true
			if topLevel && binding.uri == w.enclosingNS {
				continue
			}
		}
		attrs = append(attrs, declarationAttr(binding))
	}
	// The insertion point's default namespace must not reach the fragment.
	if topLevel && !declaresDefault && w.enclosingNS != "" {
		attrs = append(attrs, declarationAttr(xmlNamespaceBinding{}))
	}
	return attrs
}

func declarationAttr(binding xmlNamespaceBinding) xml.Attr {
	if binding.prefix == "" {
		return xml.Attr{Name: xml.Name{Local: "xmlns"}, Value: binding.uri}
	}
	return xml.Attr{Name: xml.Name{Local: "xmlns:" + binding.prefix}, Value: binding.uri}
}

func (w *xmlFragmentWriter) elementName(name xml.Name) (string, error) {
	if len(name.Space) > maxXMLNamespaceBytes {
		return "", fmt.Errorf("%w: element namespace is too long", errXMLValueTooLarge)
	}
	if !validXMLNCName(name.Local) {
		return "", fmt.Errorf("%w: element name %q", errInvalidXMLValue, name.Local)
	}
	if w.scope.defaultURI() == name.Space {
		w.use("")
		return name.Local, nil
	}
	if prefix, ok := w.scope.prefixFor(name.Space); ok {
		w.use(prefix)
		return prefix + ":" + name.Local, nil
	}
	if !w.repair {
		return "", fmt.Errorf("%w: element prefix %q is reserved or not bound to a namespace", errInvalidXMLValue, name.Space)
	}
	if name.Space == xmlLangNamespace {
		return "xml:" + name.Local, nil
	}
	// The element is written in the namespace the decoder reported.
	binding := xmlNamespaceBinding{uri: name.Space}
	if !validXMLDeclaration(binding) {
		return "", fmt.Errorf("%w: element namespace %q", errInvalidXMLValue, name.Space)
	}
	return name.Local, w.scope.push(binding)
}

// writtenAttributes returns attrs without their declarations, each name
// spelled as it is written.
func (w *xmlFragmentWriter) writtenAttributes(attrs []xml.Attr) ([]xml.Attr, error) {
	written := make([]xml.Attr, 0, len(attrs))
	for _, attr := range attrs {
		if _, ok := xmlnsBinding(attr); ok {
			continue
		}
		name, err := w.attributeName(attr.Name)
		if err != nil {
			return nil, err
		}
		w.useContentPrefixes(attr.Value)
		written = append(written, xml.Attr{Name: xml.Name{Local: name}, Value: attr.Value})
	}
	return written, nil
}

// attributeName spells a qualified attribute with a bound prefix. XML
// Namespaces Section 6.2: the default declaration never reaches an attribute.
func (w *xmlFragmentWriter) attributeName(name xml.Name) (string, error) {
	switch name.Space {
	case "":
		return name.Local, nil
	case xmlLangNamespace:
		return "xml:" + name.Local, nil
	}
	if prefix, ok := w.scope.prefixFor(name.Space); ok {
		w.use(prefix)
		return prefix + ":" + name.Local, nil
	}
	if !w.repair {
		return "", fmt.Errorf("%w: attribute prefix %q is not bound to a namespace", errInvalidXMLValue, name.Space)
	}
	binding := xmlNamespaceBinding{prefix: w.freshPrefix(), uri: name.Space}
	if !validXMLDeclaration(binding) {
		return "", fmt.Errorf("%w: attribute namespace %q", errInvalidXMLValue, name.Space)
	}
	return binding.prefix + ":" + name.Local, w.scope.push(binding)
}

func (w *xmlFragmentWriter) freshPrefix() string {
	for {
		w.generated++
		prefix := "ns" + strconv.Itoa(w.generated)
		if _, declared := w.scope.current[prefix]; !declared {
			return prefix
		}
	}
}

// use records that the open top-level element depends on the binding in force
// for prefix, when the fragment inherited it.
func (w *xmlFragmentWriter) use(prefix string) {
	if index, ok := w.scope.current[prefix]; ok && index < w.inherited {
		w.used[index] = struct{}{}
	}
}

// useContentPrefixes records the prefixes text or an attribute value may name
// something with. Only the vocabulary knows which values hold QNames, so
// anything shaped like a prefix counts, and any value may hold an unprefixed
// name, which resolves against the default namespace.
func (w *xmlFragmentWriter) useContentPrefixes(value string) {
	if w.inherited == 0 || strings.Trim(value, xmlWhitespace) == "" {
		return
	}
	w.use("")
	nameStart := 0
	for i, r := range value {
		switch {
		case r == ':':
			w.use(strings.TrimLeftFunc(value[nameStart:i], func(r rune) bool { return !xmlNameStartCharacter(r) }))
			nameStart = i + 1
		case !xmlNameCharacter(r):
			nameStart = i + utf8.RuneLen(r)
		}
	}
}

// xmlLangNamespace is the namespace the XML specification reserves for the
// "xml" prefix. Decoder.Token binds that prefix itself rather than from the
// document, so xml:lang always arrives resolved to this namespace and never as
// the bare prefix, and this is the one spelling every reader of it compares
// against. Only a decode path built on RawToken sees the prefix.
const xmlLangNamespace = "http://www.w3.org/XML/1998/namespace"

// inScopeLang returns the xml:lang declared on start, or inherited when start
// declares none.
func inScopeLang(start xml.StartElement, inherited string) string {
	for _, attr := range start.Attr {
		if attr.Name.Local != "lang" {
			continue
		}
		if attr.Name.Space == xmlLangNamespace {
			return strings.TrimSpace(attr.Value)
		}
	}
	return inherited
}

// maxLanguageTagOctets bounds the xml:lang stored with a property value. The
// client chooses it, and everyone who reads the property is sent it.
const maxLanguageTagOctets = 64

// validLanguageTag reports whether lang, as inScopeLang returns it, may be
// stored as a property value's language: empty, for none, or of the shape BCP
// 47 gives a language tag, hyphenated parts of 1 to 8 ASCII letters or digits.
func validLanguageTag(lang string) bool {
	if lang == "" {
		return true
	}
	if len(lang) > maxLanguageTagOctets {
		return false
	}
	for part := range strings.SplitSeq(lang, "-") {
		if len(part) < 1 || len(part) > 8 || strings.ContainsFunc(part, notASCIIAlphanumeric) {
			return false
		}
	}
	return true
}

func notASCIIAlphanumeric(r rune) bool {
	return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9')
}
