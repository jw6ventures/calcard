package dav

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// pageCountingDeadProperties counts the pages the PostgreSQL dead property
// reads return: how many properties in all, and the most in one page.
type pageCountingDeadProperties struct {
	store.DeadPropertyRepository
	rows, largest int
}

func (c *pageCountingDeadProperties) count(page store.DeadPropertyPage, err error) (store.DeadPropertyPage, error) {
	c.rows += len(page.Properties)
	c.largest = max(c.largest, len(page.Properties))
	return page, err
}

func (c *pageCountingDeadProperties) ListByResourcesSelected(ctx context.Context, paths []string, names []store.QName, after *store.DeadProperty, maxBytes int) (store.DeadPropertyPage, error) {
	return c.count(c.DeadPropertyRepository.ListByResourcesSelected(ctx, paths, names, after, maxBytes))
}

func (c *pageCountingDeadProperties) ListNamesByResources(ctx context.Context, paths []string, after *store.DeadProperty, maxBytes int) (store.DeadPropertyPage, error) {
	return c.count(c.DeadPropertyRepository.ListNamesByResources(ctx, paths, after, maxBytes))
}

// emptyPropertiesPatch is a PROPPATCH body setting count empty urn:x
// properties named after first.
func emptyPropertiesPatch(first, count int) string {
	var body strings.Builder
	body.WriteString(`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop>`)
	for i := first; i < first+count; i++ {
		fmt.Fprintf(&body, "<X:p%05d/>", i)
	}
	body.WriteString(`</D:prop></D:set></D:propertyupdate>`)
	return body.String()
}

// A collection holding as many empty dead properties as the quota allows is
// read a page of rows at a time from PostgreSQL by DAV:allprop and
// DAV:propname: under a ceiling the properties pass, the answer is 507 having
// read no more than the ceiling holds and a page besides; with no ceiling,
// every one is answered, still in pages.
func TestPostgres_ManyEmptyDeadPropertiesAreReadAPageAtATime(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Many"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	collection := calendarCollectionResourcePath(cal.ID) + "/"
	count := store.MaxDeadPropertiesPerResource
	if rr := serveDirectAs(h, owner, "PROPPATCH", collection, "", emptyPropertiesPatch(0, count)); rr.Code != http.StatusMultiStatus || strings.Contains(rr.Body.String(), "HTTP/1.1 507") {
		t.Fatalf("PROPPATCH = %d: %.300s", rr.Code, rr.Body.String())
	}
	counter := &pageCountingDeadProperties{DeadPropertyRepository: database.DeadProperties}
	database.DeadProperties = counter
	const maxBytes = 16 << 10
	rendered := len(`<p00000 xmlns="urn:x"></p00000>`)
	for _, tc := range []struct{ name, body string }{{"allprop", allpropBody}, {"propname", propnameBody}} {
		t.Run(tc.name, func(t *testing.T) {
			*counter = pageCountingDeadProperties{DeadPropertyRepository: counter.DeadPropertyRepository}
			h.cfg = byteBudgetConfig(maxBytes)
			if rr := serveDirectAs(h, owner, "PROPFIND", collection, "0", tc.body); rr.Code != http.StatusInsufficientStorage {
				t.Fatalf("status = %d, want 507: %.300s", rr.Code, rr.Body.String())
			}
			if limit := maxBytes/rendered + store.DeadPropertyPageRows; counter.largest > store.DeadPropertyPageRows || counter.rows > limit {
				t.Fatalf("read %d properties, at most %d a page; want pages of at most %d and no more than %d", counter.rows, counter.largest, store.DeadPropertyPageRows, limit)
			}

			*counter = pageCountingDeadProperties{DeadPropertyRepository: counter.DeadPropertyRepository}
			h.cfg = byteBudgetConfig(math.MaxInt)
			response := decodeMultistatus(t, serveDirectAs(h, owner, "PROPFIND", collection, "0", tc.body)).responseForHref(t, collection)
			response.assertPropStatus(t, qn("urn:x", "p00000"), http.StatusOK)
			response.assertPropStatus(t, qn("urn:x", fmt.Sprintf("p%05d", count-1)), http.StatusOK)
			if counter.rows != count || counter.largest != store.DeadPropertyPageRows {
				t.Fatalf("read %d properties, at most %d a page; want all %d in pages of %d", counter.rows, counter.largest, count, store.DeadPropertyPageRows)
			}
		})
	}
}

// RFC 4918 §9.2.1: a PROPPATCH that would take a resource past its dead
// property quotas fails its dead properties with 507 (Insufficient Storage)
// and every other instruction with 424, and, being atomic, changes nothing --
// not even the live property it set beside them. MKCALENDAR, which sets
// properties as it creates the collection (RFC 4791 §5.3.1), is refused the
// same way and creates nothing.
func TestPostgres_DeadPropertyQuotasRefuseTheWholeUpdate(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Original"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	collection := calendarCollectionResourcePath(cal.ID) + "/"
	assertUnchanged := func(t *testing.T, stored int) {
		t.Helper()
		after, err := database.Calendars.GetByID(ctx, cal.ID)
		if err != nil || after.Name != "Original" {
			t.Fatalf("calendar after the refused PROPPATCH = %+v, %v; want its name unchanged", after, err)
		}
		properties, err := database.DeadProperties.ListByResources(ctx, []string{calendarCollectionResourcePath(cal.ID)})
		if err != nil || len(properties) != stored {
			t.Fatalf("stored %d dead properties, %v; want %d", len(properties), err, stored)
		}
	}

	t.Run("count", func(t *testing.T) {
		count := store.MaxDeadPropertiesPerResource - 1
		if rr := serveDirectAs(h, owner, "PROPPATCH", collection, "", emptyPropertiesPatch(0, count)); rr.Code != http.StatusMultiStatus || strings.Contains(rr.Body.String(), "HTTP/1.1 507") {
			t.Fatalf("PROPPATCH within the quota = %d: %.300s", rr.Code, rr.Body.String())
		}
		rr := serveDirectAs(h, owner, "PROPPATCH", collection, "",
			`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop><D:displayname>Renamed</D:displayname><X:extra1/><X:extra2/></D:prop></D:set></D:propertyupdate>`)
		response := decodeMultistatus(t, rr).responseForHref(t, collection)
		response.assertPropstatNames(t, http.StatusInsufficientStorage, qn("urn:x", "extra1"), qn("urn:x", "extra2"))
		response.assertPropstatNames(t, http.StatusFailedDependency, davQN("displayname"))
		assertUnchanged(t, count)
	})

	t.Run("stored octets", func(t *testing.T) {
		// Trading one empty property for the first large one keeps the count
		// under its quota, so only the stored octets refuse the second.
		big := strings.Repeat("v", store.MaxDeadPropertyBytesPerResource/2)
		if rr := serveDirectAs(h, owner, "PROPPATCH", collection, "",
			`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:remove><D:prop><X:p00000/></D:prop></D:remove><D:set><D:prop><X:big1>`+big+`</X:big1></D:prop></D:set></D:propertyupdate>`); rr.Code != http.StatusMultiStatus || strings.Contains(rr.Body.String(), "HTTP/1.1 507") {
			t.Fatalf("PROPPATCH within the quota = %d: %.300s", rr.Code, rr.Body.String())
		}
		stored := store.MaxDeadPropertiesPerResource - 1
		rr := serveDirectAs(h, owner, "PROPPATCH", collection, "",
			`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x"><D:set><D:prop><D:displayname>Renamed</D:displayname><X:big2>`+big+`</X:big2></D:prop></D:set></D:propertyupdate>`)
		response := decodeMultistatus(t, rr).responseForHref(t, collection)
		response.assertPropstatNames(t, http.StatusInsufficientStorage, qn("urn:x", "big2"))
		response.assertPropstatNames(t, http.StatusFailedDependency, davQN("displayname"))
		assertUnchanged(t, stored)
	})

	t.Run("MKCALENDAR", func(t *testing.T) {
		body := strings.Replace(strings.Replace(emptyPropertiesPatch(0, store.MaxDeadPropertiesPerResource+1),
			`<D:propertyupdate xmlns:D="DAV:" xmlns:X="urn:x">`, `<C:mkcalendar xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:x">`, 1),
			`</D:propertyupdate>`, `</C:mkcalendar>`, 1)
		// The default bound on instructions sits at the quota, so it is lifted
		// for the quota itself to answer.
		cfg := &config.Config{}
		cfg.DAV.MaxRequestedProperties = math.MaxInt
		unbounded := NewDavServer(Options{Store: database, Config: cfg})
		rr := serveDirectAs(unbounded, owner, "MKCALENDAR", "/dav/calendars/crowded/", "", body)
		response := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/crowded")
		response.assertPropStatus(t, qn("urn:x", "p00000"), http.StatusInsufficientStorage)
		calendars, err := database.Calendars.ListByUser(ctx, owner.ID)
		if err != nil || len(calendars) != 1 {
			t.Fatalf("calendars after the refused MKCALENDAR = %d, %v; want the original alone", len(calendars), err)
		}
	})
}
