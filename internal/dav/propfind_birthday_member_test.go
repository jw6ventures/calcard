package dav

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// birthdayMemberSelections are the PROPFIND selection modes a birthday member
// is answered in.
var birthdayMemberSelections = []struct{ name, body string }{
	{"getetag getcontenttype resourcetype", propfindSelectorBody(`<D:getetag/><D:getcontenttype/><D:resourcetype/><D:getlastmodified/><D:current-user-privilege-set/>`)},
	{"allprop", `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`},
	{"propname", `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`},
}

// rawMultistatusResponses splits a multistatus body into the octets of each
// DAV:response it holds, keyed by the response's first DAV:href.
func rawMultistatusResponses(t *testing.T, body []byte) map[string]string {
	t.Helper()
	decoder := xml.NewDecoder(bytes.NewReader(body))
	responses := map[string]string{}
	depth := 0
	var start int64
	var href strings.Builder
	inHref, sawHref := false, false
	for {
		offset := decoder.InputOffset()
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return responses
		}
		if err != nil {
			t.Fatalf("decode multistatus: %v; body: %s", err, body)
		}
		switch el := token.(type) {
		case xml.StartElement:
			depth++
			switch {
			case depth == 2 && el.Name == davQN("response"):
				start, sawHref = offset, false
				href.Reset()
			case depth == 3 && el.Name == davQN("href") && !sawHref:
				inHref = true
			}
		case xml.CharData:
			if inHref {
				href.Write(el)
			}
		case xml.EndElement:
			if inHref {
				inHref, sawHref = false, true
			}
			if depth == 2 && el.Name == davQN("response") {
				responses[strings.TrimSpace(href.String())] = string(body[start:decoder.InputOffset()])
			}
			depth--
		}
	}
}

// birthdayMemberExists reports whether a PROPFIND answer finds the member at
// href: a multistatus whose one response names it with a 200 propstat.
func birthdayMemberExists(t *testing.T, code int, body []byte, href string) bool {
	t.Helper()
	if code != http.StatusMultiStatus {
		return false
	}
	ms, err := parseMultistatus(body)
	if err != nil {
		t.Fatalf("decode multistatus: %v; body: %s", err, body)
	}
	for _, resp := range ms.Responses {
		if !slices.Contains(resp.Hrefs, href) {
			continue
		}
		for _, ps := range resp.Propstats {
			if strings.Contains(ps.Status, " 200 ") {
				return true
			}
		}
	}
	return false
}

// A PROPFIND of a generated birthday member answers for that member alone, at
// Depth: 0 and at Depth: 1 alike, as the collection's own listing answers for
// it, octet for octet. It finds exactly the names a GET finds, a name that
// finds nothing answers 404 as an absent stored member does, and the answer
// reads at most the one contact its name identifies and never lists the
// collection, so the listing's row budget does not refuse it.
func TestPropfindBirthdayMemberAnswersForTheMember(t *testing.T) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	overBudget := &config.Config{}
	overBudget.DAV.MaxReportCandidateRows = 3
	books, contacts, names, unstorable := birthdayGetFixture()
	reference, _ := birthdayGetServer(unlimited, books, contacts)
	user := &store.User{ID: 1}
	names = append(append(names, unstorable...), "", "birthday-5-alice@calcard.txt")

	for _, selection := range birthdayMemberSelections {
		listing := serveDirectAs(reference, user, "PROPFIND", birthdayCalendarHref(), "1", selection.body)
		if listing.Code != http.StatusMultiStatus {
			t.Fatalf("%s: listing status = %d: %s", selection.name, listing.Code, listing.Body.String())
		}
		listed := rawMultistatusResponses(t, listing.Body.Bytes())
		for _, cfg := range []*config.Config{unlimited, overBudget} {
			h, counting := birthdayGetServer(cfg, books, contacts)
			found := 0
			for _, name := range names {
				href := calendarObjectHref(birthdayCalendarHref(), name)
				exists := serveDirectAs(reference, user, http.MethodGet, href, "", "").Code == http.StatusOK
				for _, depth := range []string{"0", "1"} {
					label := fmt.Sprintf("%s budget=%d Depth:%s %q", selection.name, cfg.DAV.MaxReportCandidateRows, depth, name)
					counting.resetCounts()
					rr := serveDirectAs(h, user, "PROPFIND", href, depth, selection.body)
					if counting.listings != 0 || counting.uidLookups > 1 {
						t.Errorf("%s listed the birthday set %d times and read %d contacts, want 0 and at most 1", label, counting.listings, counting.uidLookups)
					}
					if got := birthdayMemberExists(t, rr.Code, rr.Body.Bytes(), href); got != exists {
						t.Errorf("%s found the member = %v, GET found it = %v; answer %d: %s", label, got, exists, rr.Code, rr.Body.String())
						continue
					}
					if !exists {
						if name == "" {
							continue
						}
						ms := decodeMultistatus(t, rr)
						ms.assertHrefs(t, href)
						if status := ms.Responses[0].Status; !strings.Contains(status, " 404 ") || len(ms.Responses[0].Propstats) != 0 {
							t.Errorf("%s answered %q with %d propstats, want a bare 404", label, status, len(ms.Responses[0].Propstats))
						}
						continue
					}
					if depth == "0" {
						found++
					}
					got := rawMultistatusResponses(t, rr.Body.Bytes())
					if len(got) != 1 || got[href] != listed[href] {
						t.Errorf("%s answered\n%s\nwant the listing's response\n%s", label, rr.Body.String(), listed[href])
					}
				}
			}
			// Each birthday in the user's own two books.
			if want := 11; found != want {
				t.Errorf("%s budget=%d: %d names answered for their member, want %d", selection.name, cfg.DAV.MaxReportCandidateRows, found, want)
			}
		}
	}
}

const birthdayCollectionGoldenPath = "testdata/propfind_birthday_collection_golden.json"

// A PROPFIND of the generated birthday collection itself answers exactly as
// it did before its members' paths were answered for: Depth: 0 and Depth: 1,
// with and without the trailing slash, in every selection mode. The
// collection's version names the year it is generated in, so its tokens are
// recorded as placeholders. CALCARD_UPDATE_GOLDEN=1 records the current
// answers instead.
func TestPropfindBirthdayCollectionMatchesGolden(t *testing.T) {
	unlimited := &config.Config{}
	unlimited.DAV.MaxReportCandidateRows = math.MaxInt
	books, contacts, _, _ := birthdayGetFixture()
	h, _ := birthdayGetServer(unlimited, books, contacts)
	user := &store.User{ID: 1}
	state, err := h.readBirthdayCollectionState(t.Context(), user.ID)
	if err != nil {
		t.Fatal(err)
	}
	yearless := strings.NewReplacer(state.syncToken(), "SYNC-TOKEN", state.tag(), "CTAG")
	got := map[string]string{}
	for _, target := range []string{birthdayCalendarHref(), strings.TrimSuffix(birthdayCalendarHref(), "/")} {
		for _, depth := range []string{"0", "1"} {
			for _, selection := range append(birthdayMemberSelections[:len(birthdayMemberSelections):len(birthdayMemberSelections)],
				struct{ name, body string }{"collection properties", propfindSelectorBody(`<D:displayname/><D:sync-token/><CS:getctag xmlns:CS="http://calendarserver.org/ns/"/><D:resourcetype/>`)}) {
				rr := serveDirectAs(h, user, "PROPFIND", target, depth, selection.body)
				got[fmt.Sprintf("%s/Depth:%s/%s", target, depth, selection.name)] = fmt.Sprintf("%d\n%s", rr.Code, yearless.Replace(rr.Body.String()))
			}
		}
	}

	if os.Getenv("CALCARD_UPDATE_GOLDEN") == "1" {
		var encoded bytes.Buffer
		encoder := json.NewEncoder(&encoded)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(got); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(birthdayCollectionGoldenPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(birthdayCollectionGoldenPath, encoded.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(birthdayCollectionGoldenPath)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]string
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) != len(got) {
		t.Errorf("golden holds %d answers, the test produced %d", len(want), len(got))
	}
	for name, body := range got {
		if body != want[name] {
			t.Errorf("%s answered\n%s\nwant\n%s", name, body, want[name])
		}
	}
}
