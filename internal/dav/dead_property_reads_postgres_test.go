package dav

import (
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// APP_DAV_MAX_MULTISTATUS_BYTES=0 turns the multistatus ceiling off, carried
// as math.MaxInt. The dead property reads are capped at what that budget has
// left, so the cap reaches PostgreSQL as a value past int4: DAV:allprop and
// a DAV:prop naming the property answer it, and DAV:propname its name, with
// no ceiling at all.
func TestPostgres_DeadPropertiesUnderAnUnlimitedMultistatusCeiling(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Unlimited"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	h.cfg = byteBudgetConfig(math.MaxInt)
	collection := calendarCollectionResourcePath(cal.ID) + "/"
	patch := `<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:example:custom"><D:set><D:prop><X:note>kept</X:note></D:prop></D:set></D:propertyupdate>`
	if rr := serveDirectAs(h.ServeHTTP, owner, "PROPPATCH", collection, "", patch); rr.Code != http.StatusMultiStatus {
		t.Fatalf("PROPPATCH = %d: %s", rr.Code, rr.Body.String())
	}
	note := qn("urn:example:custom", "note")
	for _, body := range []string{
		`<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`,
		`<D:propfind xmlns:D="DAV:" xmlns:X="urn:example:custom"><D:prop><X:note/></D:prop></D:propfind>`,
	} {
		ms := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, owner, "PROPFIND", collection, "1", body))
		ms.responseForHref(t, collection).assertPropValue(t, note, http.StatusOK, "kept")
	}
	rr := serveDirectAs(h.ServeHTTP, owner, "PROPFIND", collection, "1", `<D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`)
	propname := decodeMultistatus(t, rr).responseForHref(t, collection)
	propname.assertPropStatus(t, note, http.StatusOK)
	if strings.Contains(rr.Body.String(), "kept") {
		t.Fatalf("propname sent a value: %s", rr.Body.String())
	}
}
