package dav

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
)

func safeUnmarshalXML(data []byte, v interface{}) error {
	return unmarshalXMLFrom(bytes.NewReader(data), v)
}

// safeUnmarshalXMLContext is safeUnmarshalXML for a decode whose work can far
// exceed reading data: it stops with ctx's error once ctx ends.
func safeUnmarshalXMLContext(ctx context.Context, data []byte, v any) error {
	return unmarshalXMLFrom(contextReader{ctx: ctx, reader: bytes.NewReader(data)}, v)
}

// contextReader fails reads once ctx has ended. It implements no
// io.ByteReader, so xml.Decoder buffers it and the check runs once a buffer.
type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func unmarshalXMLFrom(reader io.Reader, v any) error {
	decoder := xml.NewDecoder(reader)
	decoder.Entity = xml.HTMLEntity
	if err := decoder.Decode(v); err != nil {
		return err
	}
	return expectXMLDocumentEnd(decoder)
}

// expectXMLDocumentEnd fails unless the decoder reaches the end of the
// document with nothing but misc content after its root. An XML document holds exactly one root element (XML 1.0 §2.1),
// so a second one after it is a second document smuggled into the body -- which
// a decoder that stops at the first root would silently accept. Comments,
// processing instructions and whitespace are the misc content the production
// allows there.
func expectXMLDocumentEnd(decoder *xml.Decoder) error {
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			return fmt.Errorf("trailing element %q after the document root", xmlNameString(token.Name))
		case xml.EndElement:
			return fmt.Errorf("trailing end element %q after the document root", xmlNameString(token.Name))
		case xml.Directive:
			return errors.New("trailing directive after the document root")
		case xml.CharData:
			if len(bytes.TrimSpace(token)) != 0 {
				return errors.New("trailing character data after the document root")
			}
		}
	}
}

// checkXMLPrefixes fails unless every element and attribute name in data, a
// document that already decoded, is a qualified name whose prefix is declared
// in scope (Namespaces in XML 1.0 §5) and no prefix is declared empty (its No
// Prefix Undeclaring constraint; xmlns="", which resets the default namespace,
// is allowed). encoding/xml passes a prefix bound to nothing off as the
// element's namespace, so a body that ignores elements of namespaces it does
// not know would ignore a mistyped one as an extension.
func checkXMLPrefixes(data []byte) error {
	decoder := xml.NewDecoder(bytes.NewReader(data))
	decoder.Entity = xml.HTMLEntity
	declared := map[string]int{"xml": 1, "xmlns": 1}
	var open [][]string
	for {
		token, err := decoder.RawToken()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			names := []xml.Name{token.Name}
			var prefixes []string
			for _, attr := range token.Attr {
				names = append(names, attr.Name)
				if attr.Name.Space == "xmlns" {
					if attr.Value == "" {
						return fmt.Errorf("prefix %q is declared empty", attr.Name.Local)
					}
					prefixes = append(prefixes, attr.Name.Local)
					declared[attr.Name.Local]++
				}
			}
			open = append(open, prefixes)
			for _, name := range names {
				if strings.Contains(name.Local, ":") || name.Space != "" && declared[name.Space] == 0 {
					return fmt.Errorf("name %q has no declared prefix", xmlNameString(name))
				}
			}
		case xml.EndElement:
			if len(open) == 0 {
				return fmt.Errorf("unexpected end element %q", xmlNameString(token.Name))
			}
			for _, prefix := range open[len(open)-1] {
				declared[prefix]--
			}
			open = open[:len(open)-1]
		}
	}
}

// validXMLNameToken reports whether value is an XML 1.0 §2.3 Name. A request
// that carries a property name as an attribute value rather than as an element
// -- DAV:expand-property does -- has to check that itself, because the decoder
// only enforces the production on names it parsed as markup.
func validXMLNameToken(value string) bool {
	if value == "" || strings.TrimSpace(value) != value {
		return false
	}
	for i, r := range value {
		if i == 0 && !xmlNameStartCharacter(r) {
			return false
		}
		if !xmlNameCharacter(r) {
			return false
		}
	}
	return true
}

// validXMLNCName reports whether value is a Namespaces in XML NCName: a Name
// without ':'. DAV:property carries the local name in name and the namespace
// separately, so a colon there cannot name a property.
func validXMLNCName(value string) bool {
	return validXMLNameToken(value) && !strings.ContainsRune(value, ':')
}

func xmlNameCharacter(r rune) bool {
	return xmlNameStartCharacter(r) || r == '-' || r == '.' || r >= '0' && r <= '9' ||
		r == '·' || r >= '̀' && r <= 'ͯ' || r >= '‿' && r <= '⁀'
}

func xmlNameStartCharacter(r rune) bool {
	return r == ':' || r == '_' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' ||
		r >= 'À' && r <= 'Ö' || r >= 'Ø' && r <= 'ö' ||
		r >= 'ø' && r <= '˿' || r >= 'Ͱ' && r <= 'ͽ' ||
		r >= 'Ϳ' && r <= '῿' || r >= '‌' && r <= '‍' ||
		r >= '⁰' && r <= '↏' || r >= 'Ⰰ' && r <= '⿯' ||
		r >= '、' && r <= '퟿' || r >= '豈' && r <= '﷏' ||
		r >= 'ﷰ' && r <= '�' || r >= '\U00010000' && r <= '\U000effff'
}

func xmlNameString(name xml.Name) string {
	if name.Space == "" {
		return name.Local
	}
	return name.Space + " " + name.Local
}

// xmlWhitespace is what XML 1.0 §2.3 defines whitespace to be. It is the exact
// set a serializer can introduce around element content, and therefore the
// exact set that can be stripped back off a DAV:href.
const xmlWhitespace = " \t\r\n"

func decodeEmptyXMLElement(decoder *xml.Decoder, start xml.StartElement) error {
	for {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			return fmt.Errorf("nested element in %s", start.Name.Local)
		case xml.CharData:
			if strings.TrimSpace(string(token)) != "" {
				return fmt.Errorf("unexpected text in %s", start.Name.Local)
			}
		case xml.EndElement:
			if token.Name == start.Name {
				return nil
			}
		}
	}
}

func decodeStrictXMLText(decoder *xml.Decoder, start xml.StartElement) (string, error) {
	var value strings.Builder
	for {
		token, err := decoder.Token()
		if err != nil {
			return "", err
		}
		switch token := token.(type) {
		case xml.CharData:
			value.Write(token)
		case xml.StartElement:
			return "", fmt.Errorf("nested element in %s", start.Name.Local)
		case xml.EndElement:
			if token.Name == start.Name {
				return value.String(), nil
			}
		}
	}
}

func xmlRootName(body []byte) (xml.Name, error) {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	for {
		token, err := decoder.Token()
		if err != nil {
			return xml.Name{}, err
		}
		if start, ok := token.(xml.StartElement); ok {
			return start.Name, nil
		}
	}
}

func directXMLChildNames(body []byte) ([]xml.Name, error) {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	depth := 0
	var names []xml.Name
	for {
		token, err := decoder.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return names, nil
			}
			return nil, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if depth == 1 {
				names = append(names, token.Name)
			}
			depth++
		case xml.EndElement:
			depth--
		}
	}
}

func countXMLName(names []xml.Name, want xml.Name) int {
	count := 0
	for _, name := range names {
		if name == want {
			count++
		}
	}
	return count
}
