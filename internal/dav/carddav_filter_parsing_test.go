package dav

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

const fnDefinedQuery = `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:"><D:prop><D:getetag/></D:prop><card:filter><card:prop-filter name="FN"/></card:filter></card:addressbook-query>`

func preparedPropFilter(name string) *cardFilter {
	filter := &cardFilter{PropFilter: []cardPropFilter{{Name: name}}}
	prepareCardFilter(filter)
	return filter
}

func TestContactMatchesCardFilterIsLinearInTheParametersOfALine(t *testing.T) {
	const count = 100_000
	for name, card := range map[string]string{
		"distinct parameters":     cardWithManyParameters(count),
		"one repeated parameter":  buildVCard("3.0", "UID:u", "FN:x", "X-A"+strings.Repeat(";P=v", count)+":value"),
		"values of one parameter": cardWithOneParameterOfManyValues(count),
	} {
		t.Run(name, func(t *testing.T) {
			// The deadline stops a superlinear parse at the budget instead of
			// letting it run for minutes.
			ctx, cancel := context.WithTimeout(t.Context(), conversionTimeBudget)
			defer cancel()
			started := time.Now()
			matched, err := contactMatchesCardFilter(ctx, store.Contact{RawVCard: card}, preparedPropFilter("FN"))
			if elapsed := time.Since(started); err != nil || elapsed > conversionTimeBudget {
				t.Fatalf("filtering a line of %d parameters took %v, budget %v: %v", count, elapsed, conversionTimeBudget, err)
			}
			if !matched {
				t.Fatal("the card's FN did not match")
			}
		})
	}
}

func TestParseVCardPropertiesKeepsParameterValuesInOrder(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		want       map[string][]string
	}{
		{"distinct", "TEL;TYPE=HOME;PREF=1:1", map[string][]string{"TYPE": {"HOME"}, "PREF": {"1"}}},
		{"repeated across cases", "TEL;TYPE=HOME;PREF=1;type=VOICE,CELL:1", map[string][]string{"TYPE": {"HOME", "VOICE", "CELL"}, "PREF": {"1"}}},
		{"quoted list", `TEL;TYPE="a,b;c:d", e :1`, map[string][]string{"TYPE": {"a,b;c:d", "e"}}},
		{"empty value", "TEL;TYPE=:1", map[string][]string{"TYPE": {""}}},
		{"nameless", "TEL;;=x;TYPE=HOME:1", map[string][]string{"TYPE": {"HOME"}}},
		{"bare", "TEL;HOME;VOICE:1", map[string][]string{"HOME": {""}, "VOICE": {""}}},
		{"bare before valued", "TEL;TYPE;TYPE=HOME:1", map[string][]string{"TYPE": {"", "HOME"}}},
		{"bare between valued", "TEL;TYPE=HOME;TYPE;TYPE=WORK:1", map[string][]string{"TYPE": {"HOME", "", "WORK"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props, err := parseVCardProperties(t.Context(), buildVCard("3.0", tc.line))
			if err != nil {
				t.Fatal(err)
			}
			i := slices.IndexFunc(props, func(p vcardProperty) bool { return p.Name == "TEL" })
			if i < 0 {
				t.Fatalf("no TEL in %+v", props)
			}
			got := props[i].Params
			if len(got) != len(tc.want) {
				t.Fatalf("params = %q, want %q", got, tc.want)
			}
			for name, values := range tc.want {
				if !slices.Equal(got[name], values) {
					t.Errorf("%s = %q, want %q", name, got[name], values)
				}
			}
		})
	}
}

// pollCountingContext ends with context.DeadlineExceeded once Err has been
// asked for more than polls times, so a test can end a context at a chosen
// point of the work without depending on timing.
type pollCountingContext struct {
	context.Context
	polls int
}

func (c *pollCountingContext) Err() error {
	if c.polls == 0 {
		return context.DeadlineExceeded
	}
	c.polls--
	return nil
}

func TestParseVCardPropertiesStopsWhenTheContextEnds(t *testing.T) {
	for name, card := range map[string]string{
		"within one line": cardWithManyParameters(4 * cardFilterCheckInterval),
		"between lines":   buildVCard("3.0", slices.Repeat([]string{"NOTE:line"}, 4*cardFilterCheckInterval)...),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := &pollCountingContext{Context: t.Context(), polls: 2}
			props, err := parseVCardProperties(ctx, card)
			if !errors.Is(err, context.DeadlineExceeded) || props != nil {
				t.Fatalf("parsed %d properties, error %v; want none and context.DeadlineExceeded", len(props), err)
			}
		})
	}
}

func TestContactMatchesCardFilterReportsAnEndedContextRatherThanNoMatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	matched, err := contactMatchesCardFilter(ctx, store.Contact{RawVCard: buildVCard("3.0", "FN:x")}, preparedPropFilter("FN"))
	if matched || !errors.Is(err, context.Canceled) {
		t.Fatalf("matched = %v, error = %v; want context.Canceled", matched, err)
	}
}

func TestCardMatchingStopsWhenTheContextEnds(t *testing.T) {
	const count = 4 * cardFilterCheckInterval
	wanted := textMatch{Text: "wanted"}
	manyTexts := append(slices.Repeat([]textMatch{{Text: "absent"}}, count-1), wanted)
	filter := &cardFilter{PropFilter: []cardPropFilter{
		{Name: "TEL", TextMatch: []textMatch{wanted}},
		{Name: "TEL", ParamFilter: []cardParamFilter{{Name: "TYPE", TextMatch: &wanted}}},
		{Name: "TEL", TextMatch: manyTexts},
	}}
	prepareCardFilter(filter)

	// Only the last property, the last value of one, or the last text-match of
	// the filter matches.
	manyProps := slices.Repeat([]vcardProperty{{Name: "TEL", Value: "other"}}, count)
	manyProps[count-1].Value = "wanted"
	values := slices.Repeat([]string{"other"}, count)
	values[count-1] = "wanted"
	manyValues := []vcardProperty{{Name: "TEL", Params: map[string][]string{"TYPE": values}}}

	for _, tc := range []struct {
		name   string
		props  []vcardProperty
		filter *cardPropFilter
	}{
		{"among properties", manyProps, &filter.PropFilter[0]},
		{"among parameter values", manyValues, &filter.PropFilter[1]},
		{"among text-matches", []vcardProperty{{Name: "TEL", Value: "wanted"}}, &filter.PropFilter[2]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !matchesCardPropFilter(t.Context(), tc.props, tc.filter) {
				t.Fatal("a live context did not reach the match")
			}
			if matchesCardPropFilter(&pollCountingContext{Context: t.Context(), polls: 2}, tc.props, tc.filter) {
				t.Fatal("matching ran on to the end after its context ended")
			}
		})
	}
}

// putCard stores card through PUT, showing the server accepts it.
func putCard(t *testing.T, h *DavServer, card string) {
	t.Helper()
	body := strings.Replace(card, "UID:u", "UID:many", 1)
	rr := serveDirectAs(h, &store.User{ID: 1}, http.MethodPut, "/dav/addressbooks/5/many.vcf", "", body)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT = %d %s, want 201", rr.Code, rr.Body.String())
	}
}

func TestAddressBookQueryOverAnAcceptedManyParameterCardMeetsItsDeadline(t *testing.T) {
	cfg := &config.Config{}
	cfg.DAV.ReportTimeout = conversionTimeBudget
	h := cardLimitsTestServer(t, cfg, 1)
	putCard(t, h, cardWithManyParameters(100_000))

	started := time.Now()
	ms := decodeMultistatus(t, cardLimitsReportRequest(t, h, fnDefinedQuery))
	if elapsed := time.Since(started); elapsed > conversionTimeBudget {
		t.Errorf("REPORT took %v against a %v deadline", elapsed, conversionTimeBudget)
	}
	if len(ms.Responses) != 2 {
		t.Fatalf("matches = %d, want both cards", len(ms.Responses))
	}
}

// A small query can ask for far more matching than its deadline allows: each
// of its param-filters reads every value of the parameter.
func TestAddressBookQueryStopsMatchingAtItsDeadline(t *testing.T) {
	cfg := &config.Config{}
	cfg.DAV.ReportTimeout = 500 * time.Millisecond
	h := cardLimitsTestServer(t, cfg, 1)
	putCard(t, h, strings.Replace(cardWithOneParameterOfManyValues(400_000), "X-A;P=", "X-A;TYPE=", 1))

	paramFilter := `<card:param-filter name="TYPE"><card:text-match>absent</card:text-match></card:param-filter>`
	query := strings.Replace(fnDefinedQuery, `<card:prop-filter name="FN"/>`,
		`<card:prop-filter name="X-A">`+strings.Repeat(paramFilter, 48)+`</card:prop-filter>`, 1)
	started := time.Now()
	rr := cardLimitsReportRequest(t, h, query)
	if elapsed := time.Since(started); elapsed > conversionTimeBudget {
		t.Errorf("REPORT took %v against a %v deadline", elapsed, cfg.DAV.ReportTimeout)
	}
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "number-of-matches-within-limits") {
		t.Fatalf("%d %s, want 403 number-of-matches-within-limits", rr.Code, rr.Body.String())
	}
}
