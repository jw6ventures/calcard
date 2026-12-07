package dav

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

func safeUnmarshalXML(data []byte, v interface{}) error {
	decoder := xml.NewDecoder(bytes.NewReader(data))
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
		if xmlNameStartCharacter(r) || r == '-' || r == '.' || r >= '0' && r <= '9' ||
			r == '·' || r >= '̀' && r <= 'ͯ' || r >= '‿' && r <= '⁀' {
			continue
		}
		return false
	}
	return true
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

var errRequestTooLarge = errors.New("request too large")

func readDAVBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if r.ContentLength > maxBytes {
		return nil, errRequestTooLarge
	}
	// An authenticated request's body is read into memory under the body
	// admission: a read's before its handler runs (admitRequestBody), a
	// built-in write's here, at its first read (admittingBody). It is handed
	// over as it is rather than copied, so the request holds it once. Only a
	// request the server did not admit -- one without a user, or a handler
	// called directly -- reads its body through the limit below.
	var body []byte
	switch b := r.Body.(type) {
	case *bufferedBody:
		body = b.take()
	case *admittingBody:
		var err error
		if body, err = b.take(); err != nil {
			return nil, err
		}
	default:
		return readLimitedBody(w, r, maxBytes)
	}
	if int64(len(body)) > maxBytes {
		return nil, errRequestTooLarge
	}
	return body, nil
}

// readLimitedBody reads a body the admission did not, up to maxBytes.
func readLimitedBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	limitedBody := http.MaxBytesReader(w, r.Body, maxBytes)
	body, err := io.ReadAll(limitedBody)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, errRequestTooLarge
		}
		return nil, err
	}
	return body, nil
}
