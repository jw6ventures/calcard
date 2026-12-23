package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A value stored in PostgreSQL before values were checked does not fail its
// owner's calendar listing, and can no longer be stored.
func TestPostgres_InvalidStoredXMLDoesNotBreakListings(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Shared"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	resource := calendarCollectionResourcePath(cal.ID)
	if err := database.DeadProperties.Apply(ctx, resource, []store.DeadPropertyMutation{
		{NamespaceURI: "urn:x", LocalName: "declaration", InnerXML: `<p xmlns="urn:x"><?xml version="1.0"?></p>`},
		{NamespaceURI: "urn:x", LocalName: "repeated", InnerXML: `<a k="1" k="2"/>`},
		{NamespaceURI: "urn:x", LocalName: "unclosed", InnerXML: `<a>`},
		{NamespaceURI: "urn:x", LocalName: ":name", InnerXML: `v`},
	}); err != nil {
		t.Fatal(err)
	}

	list := func() davResponse {
		return decodeMultistatus(t, serveDirectAs(h, owner, "PROPFIND", "/dav/calendars/", "1", "")).responseForHref(t, resource+"/")
	}
	listed := list()
	for name, children := range map[string][]davElement{
		"declaration": {{Name: qn("urn:x", "p")}},
		"repeated":    {{Name: qn("", "a"), Attr: attrsOf("", "k", "1")}},
		"unclosed":    nil,
	} {
		want := davElement{Name: qn("urn:x", name), Children: children}
		assertDeadPropertyTree(t, listed.assertPropStatus(t, want.Name, http.StatusOK), want)
	}

	if rr := serveDirectAs(h, owner, "PROPPATCH", resource+"/", "", customPropertyPatch("", `<p><?xml version="1.0"?></p>`)); rr.Code != http.StatusBadRequest {
		t.Fatalf("PROPPATCH of an XML declaration = %d, want 400: %s", rr.Code, rr.Body.String())
	}
	rr := serveDirectAs(h, owner, "PROPPATCH", resource+"/", "", customPropertyPatch("", `<X:meta X:k="1">v</X:meta>`))
	decodeMultistatus(t, rr).responseForHref(t, resource+"/").assertPropStatus(t, qn("urn:x", "meta"), http.StatusOK)
	want := davElement{Name: qn("urn:x", "meta"), Children: []davElement{{Name: qn("urn:x", "meta"), Text: "v", Attr: attrsOf("urn:x", "k", "1")}}}
	assertDeadPropertyTree(t, list().assertPropStatus(t, want.Name, http.StatusOK), want)

	rr = serveDirectAs(h, owner, "PROPPATCH", resource+"/", "", `<D:propertyupdate xmlns:D="DAV:"><D:remove><D:prop><:name xmlns="urn:x"/></D:prop></D:remove></D:propertyupdate>`)
	decodeMultistatus(t, rr).responseForHref(t, resource+"/")
	page, err := database.DeadProperties.ListNamesByResources(ctx, []string{resource}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, property := range page.Properties {
		if property.LocalName == ":name" {
			t.Fatal("property stored under an invalid name survived its removal")
		}
	}
}
