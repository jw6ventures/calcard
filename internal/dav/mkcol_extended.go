package dav

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/jw6ventures/calcard/internal/store"
)

// errMkcolBodyType is a MKCOL body whose root element is not DAV:mkcol. RFC
// 5689 §3 reserves those for future use, and RFC 4918 §9.3 has a server answer
// 415 for a MKCOL body it does not understand.
var errMkcolBodyType = errors.New("MKCOL body is not a DAV:mkcol document")

// mkcolRequest is the extended MKCOL body (RFC 5689 §5.1): the properties its
// DAV:set elements set, in document order.
type mkcolRequest struct {
	Properties []proppatchProperty
}

func (r *mkcolRequest) UnmarshalXML(dec *xml.Decoder, start xml.StartElement) error {
	if start.Name != davQName("mkcol") {
		return fmt.Errorf("%w: root %q", errMkcolBodyType, xmlNameString(start.Name))
	}
	*r = mkcolRequest{}
	rootLang := inScopeLang(start, "")
	values := newPropertyValueReader()
	if err := values.scope.enter(start); err != nil {
		return err
	}
	return decodeElementOnly(dec, start, func(child xml.StartElement) error {
		if child.Name.Space != namespaceDAV {
			// RFC 4918 §17: an extension element is processed as if it were
			// not there.
			return dec.Skip()
		}
		if child.Name != davQName("set") {
			return fmt.Errorf("unexpected MKCOL instruction %q", xmlNameString(child.Name))
		}
		instruction, err := decodeProppatchInstruction(dec, child, false, rootLang, values)
		if err != nil {
			return err
		}
		r.Properties = append(r.Properties, instruction.Properties...)
		return nil
	})
}

// mkcolRefusals are the properties of an extended MKCOL body the server cannot
// set, by the condition their DAV:propstat names.
type mkcolRefusals struct {
	resourceType bool
	protected    []xml.Name
	other        []xml.Name
}

func (r mkcolRefusals) names() []xml.Name {
	names := slices.Concat(r.protected, r.other)
	if r.resourceType {
		names = append(names, davQName("resourcetype"))
	}
	return names
}

// readMkcolRequest reads the optional MKCOL body (RFC 5689 / RFC 6352 §5.2)
// and returns the properties it sets. The book is created at the Request-URI
// whatever its display name (RFC 4918 §9.3): the name it answers at is the
// segment, and the display name is stored apart. A body setting a property
// the server cannot set is refused whole, and nothing is created (RFC 5689
// §3).
func (h *DavServer) readMkcolRequest(w http.ResponseWriter, r *http.Request) (store.AddressBookProperties, bool) {
	if r.Body == nil || r.Body == http.NoBody {
		return store.AddressBookProperties{}, true
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return store.AddressBookProperties{}, false
	}
	if len(body) == 0 {
		return store.AddressBookProperties{}, true
	}
	if h.refusePropertyUpdatePastLimit(w, r, body) {
		return store.AddressBookProperties{}, false
	}
	var request mkcolRequest
	if err := safeUnmarshalXMLContext(r.Context(), body, &request); err != nil {
		if errors.Is(err, errMkcolBodyType) {
			http.Error(w, "unsupported MKCOL body", http.StatusUnsupportedMediaType)
		} else {
			h.writePropertyBodyError(w, r, err, "invalid MKCOL body")
		}
		return store.AddressBookProperties{}, false
	}
	properties, refused := applyMkcolProperties(request.Properties)
	if len(refused.names()) != 0 {
		h.writeMkcolRefused(w, request.Properties, refused)
		return store.AddressBookProperties{}, false
	}
	return properties, true
}

// applyMkcolProperties applies the body's properties in document order,
// collecting those an address book cannot be created with.
func applyMkcolProperties(requested []proppatchProperty) (store.AddressBookProperties, mkcolRefusals) {
	var properties store.AddressBookProperties
	var refused mkcolRefusals
	for _, property := range requested {
		switch property.Name {
		case davQName("resourcetype"):
			if !createsAddressBook(property) {
				refused.resourceType = true
			}
		case davQName("displayname"):
			// A display name that is empty or white space names nothing a
			// client could show, as a PROPPATCH of one is refused.
			if property.HasElement || property.Text == "" || !validLanguageTag(property.Lang) {
				refused.other = append(refused.other, property.Name)
				continue
			}
			properties.DisplayName = stringPtr(property.Text)
			properties.DisplayNameLang = patchedLang(property, false)
		case cardDAVQName("addressbook-description"):
			if property.HasElement || !validLanguageTag(property.Lang) {
				refused.other = append(refused.other, property.Name)
				continue
			}
			properties.Description = stringPtr(property.Text)
			properties.DescriptionLang = patchedLang(property, false)
		default:
			if _, protected := protectedLiveProperties[property.Name]; protected {
				if _, settable := settableLiveProperties[property.Name]; !settable {
					refused.protected = append(refused.protected, property.Name)
					continue
				}
			}
			refused.other = append(refused.other, property.Name)
		}
	}
	return properties, refused
}

// createsAddressBook reports whether a DAV:resourcetype value asks for what a
// MKCOL creates here: a DAV:collection, which RFC 5689 §3 requires it to name,
// that is a CARDDAV:addressbook or, as for a MKCOL without a body, of no
// further type.
func createsAddressBook(property proppatchProperty) bool {
	var value struct {
		Types []struct{ XMLName xml.Name } `xml:",any"`
	}
	if err := safeUnmarshalXML([]byte("<resourcetype>"+property.InnerXML+"</resourcetype>"), &value); err != nil {
		return false
	}
	collection := false
	for _, resourceType := range value.Types {
		switch resourceType.XMLName {
		case davQName("collection"):
			collection = true
		case cardDAVQName("addressbook"):
		default:
			return false
		}
	}
	return collection
}

// mkcolResponse is the DAV:mkcol-response body (RFC 5689 §5.2) of an
// extended MKCOL refused for a property it sets.
type mkcolResponse struct {
	XMLName   xml.Name   `xml:"d:mkcol-response"`
	XmlnsD    string     `xml:"xmlns:d,attr"`
	XmlnsCal  string     `xml:"xmlns:cal,attr"`
	XmlnsCard string     `xml:"xmlns:card,attr"`
	XmlnsCS   string     `xml:"xmlns:cs,attr"`
	XmlnsICAL string     `xml:"xmlns:ical,attr"`
	Propstat  []propstat `xml:"d:propstat"`
}

// writeMkcolRefused refuses an extended MKCOL for the properties refused
// names: RFC 5689 §3 answers a DAV:mkcol-response giving each of them its
// status, 403 here, and every other property the body sets 424. A resource
// type the server does not create names DAV:valid-resourcetype (§3.3). Each
// property element carries its own namespace declaration, so the answer can
// encode to far more than the body submitted; it is held to the multistatus
// byte ceiling, answered 507 past it as writeBoundedMultiStatus does, before
// any status is committed.
func (h *DavServer) writeMkcolRefused(w http.ResponseWriter, requested []proppatchProperty, refused mkcolRefusals) {
	payload := mkcolResponse{
		XmlnsD:    namespaceDAV,
		XmlnsCal:  namespaceCalDAV,
		XmlnsCard: namespaceCardDAV,
		XmlnsCS:   "http://calendarserver.org/ns/",
		XmlnsICAL: "http://apple.com/ns/ical/",
	}
	add := func(names []xml.Name, status string, condition *propstatError) {
		if names = uniqueXMLNames(names); len(names) != 0 {
			payload.Propstat = append(payload.Propstat, propstat{PropNames: names, Status: status, Error: condition})
		}
	}
	if refused.resourceType {
		add([]xml.Name{davQName("resourcetype")}, httpStatusForbidden, &propstatError{ValidResourceType: &struct{}{}})
	}
	add(refused.protected, httpStatusForbidden, &propstatError{CannotModifyProtectedProperty: &struct{}{}})
	add(refused.other, httpStatusForbidden, nil)

	failed := make(map[xml.Name]struct{})
	for _, name := range refused.names() {
		failed[name] = struct{}{}
	}
	var dependencies []xml.Name
	for _, property := range requested {
		if _, ok := failed[property.Name]; !ok {
			dependencies = append(dependencies, property.Name)
		}
	}
	add(dependencies, httpStatusFailedDependency, nil)
	h.writeBoundedXML(w, http.StatusForbidden, payload)
}
