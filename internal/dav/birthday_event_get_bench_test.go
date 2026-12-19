package dav

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// BenchmarkBirthdayEventGet serves a GET of one generated birthday resource
// for a user holding contacts birthday contacts, reporting the contact rows
// each GET reads and how often it lists the whole birthday set, under the
// default row budget and with it off.
func BenchmarkBirthdayEventGet(b *testing.B) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	for _, budget := range []struct {
		name string
		cfg  *config.Config
	}{
		{name: "budget=default", cfg: &config.Config{}},
		{name: "budget=off", cfg: unlimited},
	} {
		for _, contacts := range []int{100, 1000, 5000} {
			b.Run(fmt.Sprintf("%s/contacts=%d", budget.name, contacts), func(b *testing.B) {
				benchmarkBirthdayEventGet(b, budget.cfg, contacts)
			})
		}
	}
}

func benchmarkBirthdayEventGet(b *testing.B, cfg *config.Config, contacts int) {
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{5: {ID: 5, UserID: 1, Name: "Contacts"}}}
	set := make(map[string]*store.Contact, contacts)
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := range contacts {
		uid := fmt.Sprintf("contact-%05d", i)
		name := fmt.Sprintf("Contact %05d", i)
		birthday := time.Date(1950+i%60, time.Month(1+i%12), 1+i%28, 0, 0, 0, 0, time.UTC)
		set["5:"+uid] = &store.Contact{ID: int64(i + 1), AddressBookID: 5, UID: uid, ResourceName: uid, DisplayName: &name, Birthday: &birthday, LastModified: modified}
	}
	h, counting := birthdayGetServer(cfg, books, set)
	user := &store.User{ID: 1}
	href := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, fmt.Sprintf("contact-%05d", contacts/2)))
	get := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, href, nil)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
		return rr
	}
	if rr := get(); rr.Code != http.StatusOK {
		b.Fatalf("GET %s status = %d: %s", href, rr.Code, rr.Body.String())
	}
	counting.resetCounts()
	b.ReportAllocs()
	for b.Loop() {
		get()
	}
	b.ReportMetric(float64(counting.rowsRead)/float64(b.N), "rows/op")
	b.ReportMetric(float64(counting.listings)/float64(b.N), "listings/op")
}
