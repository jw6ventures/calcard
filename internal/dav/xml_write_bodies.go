package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

type proppatchRequest struct {
	XMLName      xml.Name
	Instructions []proppatchInstruction
}

type proppatchInstruction struct {
	Remove     bool
	Properties []proppatchProperty
}

type proppatchProperty struct {
	Name     xml.Name
	InnerXML string
	Text     string
	// Lang is the in-scope xml:lang for this property's value, empty when none
	// applies. RFC 4918 §4.3 scopes the attribute in the normal XML way, so a
	// declaration on an ancestor of the property element reaches it.
	Lang       string
	HasElement bool
}

func (r *proppatchRequest) UnmarshalXML(dec *xml.Decoder, start xml.StartElement) error {
	if start.Name.Space != "DAV:" || start.Name.Local != "propertyupdate" {
		return fmt.Errorf("unexpected PROPPATCH root %q", xmlNameString(start.Name))
	}
	*r = proppatchRequest{XMLName: start.Name}
	rootLang := inScopeLang(start, "")
	values := newPropertyValueReader()
	if err := values.scope.enter(start); err != nil {
		return err
	}
	for {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if token.Name.Space != "DAV:" || (token.Name.Local != "set" && token.Name.Local != "remove") {
				return fmt.Errorf("unexpected PROPPATCH instruction %q", xmlNameString(token.Name))
			}
			instruction, err := decodeProppatchInstruction(dec, token, token.Name.Local == "remove", rootLang, values)
			if err != nil {
				return err
			}
			r.Instructions = append(r.Instructions, instruction)
		case xml.EndElement:
			if token.Name == start.Name {
				return nil
			}
		}
	}
}

func decodeProppatchInstruction(dec *xml.Decoder, start xml.StartElement, remove bool, inheritedLang string, values *propertyValueReader) (proppatchInstruction, error) {
	instruction := proppatchInstruction{Remove: remove}
	instructionLang := inScopeLang(start, inheritedLang)
	defer values.scope.popTo(len(values.scope.bindings))
	if err := values.scope.enter(start); err != nil {
		return instruction, err
	}
	seenProp := false
	for {
		token, err := dec.Token()
		if err != nil {
			return instruction, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if seenProp || token.Name.Space != "DAV:" || token.Name.Local != "prop" {
				return instruction, errors.New("PROPPATCH instruction must contain one DAV:prop")
			}
			seenProp = true
			properties, err := decodeProppatchProperties(dec, token, instructionLang, values)
			if err != nil {
				return instruction, err
			}
			// Removal takes any name: it is the only way to clear a property
			// stored before names were checked.
			if !remove {
				if err := checkPropertyNames(properties); err != nil {
					return instruction, err
				}
			}
			instruction.Properties = properties
		case xml.EndElement:
			if token.Name == start.Name {
				if !seenProp {
					return instruction, errors.New("PROPPATCH instruction is missing DAV:prop")
				}
				if len(instruction.Properties) == 0 {
					return instruction, errors.New("PROPPATCH DAV:prop is empty")
				}
				return instruction, nil
			}
		}
	}
}

func decodeProppatchProperties(dec *xml.Decoder, start xml.StartElement, inheritedLang string, values *propertyValueReader) ([]proppatchProperty, error) {
	var properties []proppatchProperty
	propLang := inScopeLang(start, inheritedLang)
	defer values.scope.popTo(len(values.scope.bindings))
	if err := values.scope.enter(start); err != nil {
		return nil, err
	}
	for {
		token, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			property, err := decodeProppatchProperty(dec, token, propLang, values)
			if err != nil {
				return nil, err
			}
			properties = append(properties, property)
		case xml.EndElement:
			if token.Name == start.Name {
				return properties, nil
			}
		}
	}
}

func checkPropertyNames(properties []proppatchProperty) error {
	for _, property := range properties {
		if !writableXMLName(property.Name) {
			return fmt.Errorf("%w: property name %q", errInvalidXMLValue, property.Name.Local)
		}
	}
	return nil
}

// maxPropertyValueBytes bounds what the values of one request are written out
// to, together. Declaring the namespaces each value uses makes it larger than
// the body it came from; more than this could not be stored on one resource.
const maxPropertyValueBytes = store.MaxDeadPropertyBytesPerResource

// propertyValueReader is what decoding the property values of one request body
// shares between them.
type propertyValueReader struct {
	scope     *xmlNamespaceScope
	remaining int // of maxPropertyValueBytes
}

func newPropertyValueReader() *propertyValueReader {
	return &propertyValueReader{scope: newXMLNamespaceScope(), remaining: maxPropertyValueBytes}
}

func decodeProppatchProperty(dec *xml.Decoder, start xml.StartElement, inheritedLang string, values *propertyValueReader) (proppatchProperty, error) {
	property := proppatchProperty{Name: start.Name, Lang: inScopeLang(start, inheritedLang)}
	defer values.scope.popTo(len(values.scope.bindings))
	if err := values.scope.enter(start); err != nil {
		return property, err
	}
	// The fragment is stored without the property element and re-parsed on its
	// own, so it carries the bindings it uses from the request around it.
	fragment := newXMLFragmentWriter(values.scope, values.remaining)
	var text strings.Builder
	for {
		token, err := dec.Token()
		if err != nil {
			return property, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			property.HasElement = true
		case xml.CharData:
			text.Write(token)
		case xml.EndElement:
			// A value may hold an element of the property's own name, so only
			// the depth tells which end tag closes the property.
			if fragment.atTopLevel() {
				if property.InnerXML, err = fragment.finish(); err != nil {
					return property, err
				}
				values.remaining -= len(property.InnerXML)
				property.Text = strings.TrimSpace(text.String())
				return property, nil
			}
		}
		if err := fragment.writeToken(token); err != nil {
			return property, err
		}
	}
}

// writePropertyBodyError answers a PROPPATCH or MKCALENDAR whose body did not
// decode: 507 for values past the server's limits, otherwise 400 with message.
func (h *DavServer) writePropertyBodyError(w http.ResponseWriter, r *http.Request, err error, message string) {
	switch {
	case errors.Is(err, errXMLValueTooLarge):
		writeInsufficientStorage(w)
	case errors.Is(err, context.Canceled):
		h.logger().Debug("PropertyBody", "%s abandoned by the client for %s: %v", r.Method, r.URL.Path, err)
		w.WriteHeader(statusClientClosedRequest)
	case errors.Is(err, context.DeadlineExceeded):
		writeStatusText(w, http.StatusServiceUnavailable)
	default:
		http.Error(w, message, http.StatusBadRequest)
	}
}

// mkcolRequest is the extended MKCOL body (RFC 5689). MKCALENDAR has its own
// stricter grammar; see mkcalendarRequest.
type mkcolRequest struct {
	XMLName xml.Name
	Set     *mkcolSet `xml:"DAV: set"`
}

type mkcolSet struct {
	Prop proppatchProp `xml:"DAV: prop"`
}

// mkcalendarRequest is the CALDAV:mkcalendar request body (RFC 4791 §9.2). The
// content model is <!ELEMENT mkcalendar (DAV:set)>: no other root element, and
// exactly one DAV:set. §5.3.1 requires the property instructions it carries to
// be processed in document order, so they are decoded into an ordered list
// rather than a struct of named fields.
type mkcalendarRequest struct {
	XMLName      xml.Name
	Instructions []proppatchInstruction
}

func (r *mkcalendarRequest) UnmarshalXML(dec *xml.Decoder, start xml.StartElement) error {
	if start.Name.Space != "urn:ietf:params:xml:ns:caldav" || start.Name.Local != "mkcalendar" {
		return fmt.Errorf("unexpected MKCALENDAR root %q", xmlNameString(start.Name))
	}
	*r = mkcalendarRequest{XMLName: start.Name}
	rootLang := inScopeLang(start, "")
	values := newPropertyValueReader()
	if err := values.scope.enter(start); err != nil {
		return err
	}
	for {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if token.Name.Space != "DAV:" || token.Name.Local != "set" {
				return fmt.Errorf("unexpected MKCALENDAR instruction %q", xmlNameString(token.Name))
			}
			if len(r.Instructions) != 0 {
				return errors.New("MKCALENDAR carries more than one DAV:set")
			}
			instruction, err := decodeProppatchInstruction(dec, token, false, rootLang, values)
			if err != nil {
				return err
			}
			r.Instructions = append(r.Instructions, instruction)
		case xml.CharData:
			// The content model is element-only, so anything but whitespace
			// between the instructions is outside the grammar.
			if strings.TrimSpace(string(token)) != "" {
				return errors.New("MKCALENDAR carries character data")
			}
		case xml.EndElement:
			if token.Name == start.Name {
				if len(r.Instructions) != 1 {
					return fmt.Errorf("MKCALENDAR carries %d DAV:set elements, want exactly 1", len(r.Instructions))
				}
				return nil
			}
		}
	}
}

// mkcalendarResponse is the CALDAV:mkcalendar-response body RFC 4791 §5.3.1
// requires of a MKCALENDAR response that carries one. §9.3 declares the element
// ANY; CalCard reports the properties it applied, mirroring a PROPPATCH
// propstat so a client can see which instructions took effect.
type mkcalendarResponse struct {
	XMLName   xml.Name   `xml:"cal:mkcalendar-response"`
	XmlnsD    string     `xml:"xmlns:d,attr"`
	XmlnsCal  string     `xml:"xmlns:cal,attr"`
	XmlnsCard string     `xml:"xmlns:card,attr"`
	XmlnsCS   string     `xml:"xmlns:cs,attr"`
	XmlnsICAL string     `xml:"xmlns:ical,attr"`
	Propstat  []propstat `xml:"d:propstat,omitempty"`
}

type proppatchProp struct {
	DisplayName                *string                `xml:"DAV: displayname"`
	ResourceType               *resourceType          `xml:"DAV: resourcetype"`
	CalendarDescription        *string                `xml:"urn:ietf:params:xml:ns:caldav calendar-description"`
	CalendarTimezone           *string                `xml:"urn:ietf:params:xml:ns:caldav calendar-timezone"`
	CalendarColor              *string                `xml:"http://apple.com/ns/ical/ calendar-color"`
	AddressBookDesc            *string                `xml:"urn:ietf:params:xml:ns:carddav addressbook-description"`
	SupportedAddressData       *supportedAddressData  `xml:"urn:ietf:params:xml:ns:carddav supported-address-data"`
	AddressBookMaxResourceSize *string                `xml:"urn:ietf:params:xml:ns:carddav max-resource-size"`
	SupportedCollationSet      *supportedCollationSet `xml:"urn:ietf:params:xml:ns:carddav supported-collation-set"`
	CustomXML                  []xml.Name             `xml:",any"`
}
