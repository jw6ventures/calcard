package dav

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

const languageTestNamespaces = `xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:A="urn:ietf:params:xml:ns:carddav" xmlns:X="urn:x"`

// languageSubject is a property a client sets text in, on the resource at
// href.
type languageSubject struct {
	name     string
	href     string
	element  string
	property xml.Name
	// member marks an event or contact, which REPORTs on its collection read.
	member bool
	// allprop marks a property DAV:allprop returns.
	allprop bool
}

func languageSubjects(f *identityFixture) []languageSubject {
	f.t.Helper()
	event, contact := f.calendarPath+"/event.ics", f.bookPath+"/contact.vcf"
	f.putEvent(event, "event")
	f.putContact(contact, "contact")
	calendar, book := f.calendarPath+"/", f.bookPath+"/"
	return []languageSubject{
		{name: "dead property of a calendar", href: calendar, element: "X:note", property: qn("urn:x", "note"), allprop: true},
		{name: "dead property of an event", href: event, element: "X:note", property: qn("urn:x", "note"), member: true, allprop: true},
		{name: "dead property of an address book", href: book, element: "X:note", property: qn("urn:x", "note"), allprop: true},
		{name: "dead property of a contact", href: contact, element: "X:note", property: qn("urn:x", "note"), member: true, allprop: true},
		{name: "calendar displayname", href: calendar, element: "D:displayname", property: davQN("displayname"), allprop: true},
		{name: "calendar-description", href: calendar, element: "C:calendar-description", property: calQN("calendar-description")},
		{name: "address book displayname", href: book, element: "D:displayname", property: davQN("displayname"), allprop: true},
		{name: "addressbook-description", href: book, element: "A:addressbook-description", property: qn(nsCardDAV, "addressbook-description")},
	}
}

func (s languageSubject) value(attrs, text string) string {
	return "<" + s.element + " " + attrs + ">" + text + "</" + s.element + ">"
}

func languageUpdate(instructions string) string {
	return `<D:propertyupdate ` + languageTestNamespaces + `>` + instructions + `</D:propertyupdate>`
}

func languageSet(properties string) string {
	return languageUpdate(`<D:set><D:prop>` + properties + `</D:prop></D:set>`)
}

// reads answers subject's property through every request that returns it.
func (s languageSubject) reads(t *testing.T, f *identityFixture) map[string]davResponse {
	t.Helper()
	named := `<D:prop><` + s.element + `/></D:prop>`
	type davRead struct{ method, target, depth, body string }
	requests := map[string]davRead{
		"PROPFIND by name": {"PROPFIND", s.href, "0", `<D:propfind ` + languageTestNamespaces + `>` + named + `</D:propfind>`},
		"expand-property": {"REPORT", s.href, "0", fmt.Sprintf(`<D:expand-property xmlns:D="DAV:"><D:property name="%s" namespace="%s"/></D:expand-property>`,
			s.property.Local, s.property.Space)},
	}
	if s.allprop {
		requests["allprop"] = davRead{"PROPFIND", s.href, "0", allpropBody}
	}
	if s.member {
		prefix, kind, collection, filter := "C", "calendar", f.calendarPath+"/", `<C:filter><C:comp-filter name="VCALENDAR"/></C:filter>`
		if strings.HasPrefix(s.href, f.bookPath) {
			prefix, kind, collection, filter = "A", "addressbook", f.bookPath+"/", `<A:filter><A:prop-filter name="FN"/></A:filter>`
		}
		report := func(depth, name, content string) davRead {
			return davRead{"REPORT", collection, depth, `<` + name + ` ` + languageTestNamespaces + `>` + content + `</` + name + `>`}
		}
		requests["multiget"] = report("0", prefix+":"+kind+"-multiget", named+`<D:href>`+s.href+`</D:href>`)
		requests["query"] = report("1", prefix+":"+kind+"-query", named+filter)
		requests["sync-collection"] = report("0", "D:sync-collection", `<D:sync-token/><D:sync-level>1</D:sync-level>`+named)
	}
	responses := make(map[string]davResponse, len(requests))
	for name, request := range requests {
		rr := f.do(f.owner, request.method, request.target, request.body, "Depth", request.depth)
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("%s of %s = %d: %s", name, s.href, rr.Code, rr.Body.String())
		}
		responses[name] = decodeMultistatus(t, rr).responseForHref(t, s.href)
	}
	return responses
}

// assertLanguage checks an element's text and its xml:lang, none when lang is
// empty.
func assertLanguage(t *testing.T, read string, el davElement, text, lang string) {
	t.Helper()
	if el.Value() != text {
		t.Errorf("%s: %s = %q, want %q", read, qnString(el.Name), el.Value(), text)
	}
	carried := "absent"
	for _, attr := range el.Attr {
		if attr.Name == qn(xmlNamespaceURI, "lang") {
			carried = fmt.Sprintf("%q", attr.Value)
		}
	}
	want := "absent"
	if lang != "" {
		want = fmt.Sprintf("%q", lang)
	}
	if carried != want {
		t.Errorf("%s: %s xml:lang is %s, want %s", read, qnString(el.Name), carried, want)
	}
}

func (s languageSubject) assertRead(t *testing.T, f *identityFixture, text, lang string) {
	t.Helper()
	for read, response := range s.reads(t, f) {
		assertLanguage(t, read, response.assertPropStatus(t, s.property, http.StatusOK), text, lang)
	}
}

func assertUpdated(t *testing.T, rr *httptest.ResponseRecorder, href string, property xml.Name) {
	t.Helper()
	decodeMultistatus(t, rr).responseForHref(t, href).assertPropStatus(t, property, http.StatusOK)
}

// RFC 4918 §4.3: a property's value keeps the xml:lang in force where it was
// set, on the property element or any element around it, and every reader
// returns it. xml:lang="" sets none, and a value set anew takes only the
// language it is set in.
func TestPostgres_PropertyLanguageIsReadBackAsItWasSet(t *testing.T) {
	f := newIdentityFixture(t)
	for _, subject := range languageSubjects(f) {
		t.Run(subject.name, func(t *testing.T) {
			steps := []struct {
				name, body, text, lang string
			}{
				{"on the property", languageSet(subject.value(`xml:lang="de"`, "wert")), "wert", "de"},
				{"set anew without one", languageSet(subject.value("", "wert")), "wert", ""},
				{"on DAV:prop", languageUpdate(`<D:set><D:prop xml:lang="fr">` + subject.value("", "valeur") + `</D:prop></D:set>`), "valeur", "fr"},
				{"same text in another", languageSet(subject.value(`xml:lang="fr-CA"`, "valeur")), "valeur", "fr-CA"},
				{"on DAV:set", languageUpdate(`<D:set xml:lang="it"><D:prop>` + subject.value("", "valore") + `</D:prop></D:set>`), "valore", "it"},
				{"on DAV:propertyupdate", `<D:propertyupdate ` + languageTestNamespaces + ` xml:lang="es"><D:set><D:prop>` + subject.value("", "valor") + `</D:prop></D:set></D:propertyupdate>`, "valor", "es"},
				{"on the property inside another", languageUpdate(`<D:set xml:lang="es"><D:prop>` + subject.value(`xml:lang="zh-Hant-TW"`, "x") + `</D:prop></D:set>`), "x", "zh-Hant-TW"},
				{"emptied inside another", languageUpdate(`<D:set xml:lang="es"><D:prop>` + subject.value(`xml:lang=""`, "none") + `</D:prop></D:set>`), "none", ""},
			}
			for _, step := range steps {
				t.Run(step.name, func(t *testing.T) {
					assertUpdated(t, f.do(f.owner, "PROPPATCH", subject.href, step.body), subject.href, subject.property)
					subject.assertRead(t, f, step.text, step.lang)
				})
			}
		})
	}
}

// Removing a property removes its language with it: the text set again without
// one has none.
func TestPostgres_RemovingAPropertyRemovesItsLanguage(t *testing.T) {
	f := newIdentityFixture(t)
	for _, subject := range languageSubjects(f) {
		if subject.name == "calendar displayname" {
			continue // A calendar's display name cannot be removed.
		}
		t.Run(subject.name, func(t *testing.T) {
			// Removal is never refused for the language the instruction is in.
			remove := `<D:remove xml:lang="not_a_tag"><D:prop><` + subject.element + `/></D:prop></D:remove>`
			for _, body := range []string{
				languageSet(subject.value(`xml:lang="de"`, "wert")),
				languageUpdate(remove),
			} {
				assertUpdated(t, f.do(f.owner, "PROPPATCH", subject.href, body), subject.href, subject.property)
			}
			for read, response := range subject.reads(t, f) {
				if el, _, found := response.findProp(t, subject.property); found && xmlLangOf(el) != "" {
					t.Errorf("%s: removed property carries xml:lang %q", read, xmlLangOf(el))
				}
			}
			assertUpdated(t, f.do(f.owner, "PROPPATCH", subject.href, languageSet(subject.value("", "wert"))), subject.href, subject.property)
			subject.assertRead(t, f, "wert", "")
		})
	}
}

// A value in a language too long or not of a language tag's shape is refused
// with 409, and the PROPPATCH, being atomic, stores nothing.
func TestPostgres_ProppatchRefusesAMalformedLanguage(t *testing.T) {
	f := newIdentityFixture(t)
	for _, subject := range languageSubjects(f) {
		t.Run(subject.name, func(t *testing.T) {
			assertUpdated(t, f.do(f.owner, "PROPPATCH", subject.href, languageSet(subject.value(`xml:lang="de"`, "wert"))), subject.href, subject.property)
			for _, lang := range []string{strings.Repeat("abcdefg-", 8) + "a", "de_DE", "en--GB"} {
				rr := f.do(f.owner, "PROPPATCH", subject.href, languageSet(subject.value(`xml:lang="`+lang+`"`, "changed")+`<X:beside>v</X:beside>`))
				response := decodeMultistatus(t, rr).responseForHref(t, subject.href)
				response.assertPropstatNames(t, http.StatusConflict, subject.property)
				response.assertPropstatNames(t, http.StatusFailedDependency, qn("urn:x", "beside"))
				subject.assertRead(t, f, "wert", "de")
				beside := languageSubject{href: subject.href, element: "X:beside", property: qn("urn:x", "beside")}
				beside.reads(t, f)["PROPFIND by name"].assertPropStatus(t, beside.property, http.StatusNotFound)
			}
		})
	}
}

// A COPY or MOVE of an event or contact takes its dead properties' languages
// with them (RFC 4918 §9.8.2, §9.9.1).
func TestPostgres_MemberTransferKeepsPropertyLanguages(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			f := newIdentityFixture(t)
			event, contact := f.calendarPath+"/event.ics", f.bookPath+"/contact.vcf"
			f.putEvent(event, "event")
			f.putContact(contact, "contact")
			book, err := f.database.AddressBooks.Create(t.Context(), store.AddressBook{UserID: f.owner.ID, Name: "Destination"})
			if err != nil {
				t.Fatal(err)
			}
			for source, destination := range map[string]string{
				event:   f.sourcePath + "/moved.ics",
				contact: collectionResourcePath(addressBookPrefix, book.ID) + "/moved.vcf",
			} {
				note := languageSubject{href: destination, element: "X:note", property: qn("urn:x", "note")}
				assertUpdated(t, f.do(f.owner, "PROPPATCH", source, languageSet(note.value(`xml:lang="de"`, "wert"))), source, note.property)
				if rr := f.do(f.owner, method, source, "", "Destination", destination); rr.Code != http.StatusCreated {
					t.Fatalf("%s %s = %d: %s", method, source, rr.Code, rr.Body.String())
				}
				note.assertRead(t, f, "wert", "de")
			}
		})
	}
}

// A COPY or MOVE of a calendar takes the languages of its name, description
// and dead properties, and of its members' dead properties, onto a new
// calendar and over one with languages of its own.
func TestPostgres_CalendarTransferKeepsPropertyLanguages(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		for _, overwrite := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s overwriting=%t", method, overwrite), func(t *testing.T) {
				f := newIdentityFixture(t)
				source, destination := f.calendarPath+"/", "/dav/calendars/target/"
				f.putEvent(source+"event.ics", "event")
				want := http.StatusCreated
				if overwrite {
					want = http.StatusNoContent
					body := `<C:mkcalendar ` + languageTestNamespaces + ` xml:lang="es"><D:set><D:prop><D:displayname>Destino</D:displayname><C:calendar-description>d</C:calendar-description></D:prop></D:set></C:mkcalendar>`
					if rr := f.do(f.owner, "MKCALENDAR", destination, body); rr.Code != http.StatusCreated {
						t.Fatalf("MKCALENDAR = %d: %s", rr.Code, rr.Body.String())
					}
				}
				subjects := []languageSubject{
					{element: "D:displayname", property: davQN("displayname")},
					{element: "C:calendar-description", property: calQN("calendar-description")},
					{element: "X:note", property: qn("urn:x", "note")},
					{href: "event.ics", element: "X:note", property: qn("urn:x", "note")},
				}
				for _, subject := range subjects {
					href := source + subject.href
					assertUpdated(t, f.do(f.owner, "PROPPATCH", href, languageSet(subject.value(`xml:lang="de"`, "wert"))), href, subject.property)
				}
				if rr := f.do(f.owner, method, source, "", "Destination", destination, "Overwrite", "T"); rr.Code != want {
					t.Fatalf("%s = %d, want %d: %s", method, rr.Code, want, rr.Body.String())
				}
				for _, subject := range subjects {
					subject.href = destination + subject.href
					subject.assertRead(t, f, "wert", "de")
				}
			})
		}
	}
}

// MKCALENDAR and an extended MKCOL store the languages of what they set.
func TestPostgres_CollectionCreationKeepsPropertyLanguages(t *testing.T) {
	f := newIdentityFixture(t)
	create := func(method, href, body string) {
		t.Helper()
		if rr := f.do(f.owner, method, href, body); rr.Code != http.StatusCreated {
			t.Fatalf("%s = %d: %s", method, rr.Code, rr.Body.String())
		}
	}
	const calendar, book = "/dav/calendars/created/", "/dav/addressbooks/created/"
	create("MKCALENDAR", calendar, `<C:mkcalendar `+languageTestNamespaces+` xml:lang="fr"><D:set><D:prop><D:displayname xml:lang="de">Arbeit</D:displayname><C:calendar-description>travail</C:calendar-description><X:note>n</X:note></D:prop></D:set></C:mkcalendar>`)
	create("MKCOL", book, languageMkcol(`xml:lang="fr"`, `<D:displayname xml:lang="de">Leute</D:displayname><A:addressbook-description>gens</A:addressbook-description>`))

	for _, want := range []struct {
		languageSubject
		text, lang string
	}{
		{languageSubject{href: calendar, element: "D:displayname", property: davQN("displayname")}, "Arbeit", "de"},
		{languageSubject{href: calendar, element: "C:calendar-description", property: calQN("calendar-description")}, "travail", "fr"},
		{languageSubject{href: calendar, element: "X:note", property: qn("urn:x", "note")}, "n", "fr"},
		{languageSubject{href: book, element: "D:displayname", property: davQN("displayname")}, "Leute", "de"},
		{languageSubject{href: book, element: "A:addressbook-description", property: qn(nsCardDAV, "addressbook-description")}, "gens", "fr"},
	} {
		want.assertRead(t, f, want.text, want.lang)
	}
}

func languageMkcol(attrs, properties string) string {
	return `<D:mkcol ` + languageTestNamespaces + ` ` + attrs + `><D:set><D:prop><D:resourcetype><D:collection/><A:addressbook/></D:resourcetype>` + properties + `</D:prop></D:set></D:mkcol>`
}

// A creation setting a property in a malformed language is refused in each
// method's own form -- 207 with 409 and 424 for MKCALENDAR, 403 naming the
// property for an extended MKCOL -- and creates nothing.
func TestPostgres_CollectionCreationRefusesAMalformedLanguage(t *testing.T) {
	f := newIdentityFixture(t)
	collections := func() int {
		t.Helper()
		calendars, err := f.database.Calendars.ListByUser(t.Context(), f.owner.ID)
		if err != nil {
			t.Fatal(err)
		}
		books, err := f.database.AddressBooks.ListByUser(t.Context(), f.owner.ID)
		if err != nil {
			t.Fatal(err)
		}
		return len(calendars) + len(books)
	}
	before := collections()

	for _, subject := range []languageSubject{
		{element: "D:displayname", property: davQN("displayname")},
		{element: "C:calendar-description", property: calQN("calendar-description")},
		{element: "X:note", property: qn("urn:x", "note")},
	} {
		body := `<C:mkcalendar ` + languageTestNamespaces + `><D:set><D:prop>` + subject.value(`xml:lang="de_DE"`, "v") + `<X:beside/></D:prop></D:set></C:mkcalendar>`
		response := decodeMultistatus(t, f.do(f.owner, "MKCALENDAR", "/dav/calendars/refused/", body)).responseForHref(t, "/dav/calendars/refused")
		response.assertPropstatNames(t, http.StatusConflict, subject.property)
		response.assertPropstatNames(t, http.StatusFailedDependency, qn("urn:x", "beside"))
	}
	for _, subject := range []languageSubject{
		{element: "D:displayname", property: davQN("displayname")},
		{element: "A:addressbook-description", property: qn(nsCardDAV, "addressbook-description")},
	} {
		rr := f.do(f.owner, "MKCOL", "/dav/addressbooks/refused/", languageMkcol("", subject.value(`xml:lang="de_DE"`, "v")))
		if rr.Code != http.StatusForbidden {
			t.Fatalf("MKCOL = %d, want 403: %s", rr.Code, rr.Body.String())
		}
		if status := mkcolResponseStatuses(t, rr)[subject.property]; !strings.Contains(status, " 403 ") {
			t.Errorf("mkcol-response answers %s %q, want 403", qnString(subject.property), status)
		}
	}
	if after := collections(); after != before {
		t.Errorf("collections = %d after refused creations, want %d", after, before)
	}
}

// DAV:expand-property replaces the hrefs a dead property holds with what they
// name, and keeps the language of the property around them.
func TestPostgres_ExpandedPropertyKeepsItsLanguage(t *testing.T) {
	f := newIdentityFixture(t)
	event := f.calendarPath + "/event.ics"
	f.putEvent(event, "event")
	target := f.calendarPath + "/"
	ref := qn("urn:x", "ref")
	assertUpdated(t, f.do(f.owner, "PROPPATCH", target, languageSet(`<X:ref xml:lang="de"><D:href>`+event+`</D:href></X:ref>`)), target, ref)

	rr := f.do(f.owner, "REPORT", target, `<D:expand-property xmlns:D="DAV:"><D:property name="ref" namespace="urn:x"><D:property name="getetag"/></D:property></D:expand-property>`, "Depth", "0")
	expanded := decodeMultistatus(t, rr).responseForHref(t, target).assertPropStatus(t, ref, http.StatusOK)
	expanded.child(t, davQN("response"))
	if got := xmlLangOf(expanded); got != "de" {
		t.Errorf("expanded property xml:lang = %q, want %q", got, "de")
	}
}
