package dav

import (
	"context"
	"strings"
	"testing"
)

// conversionCase is one property-level conversion: the content lines of a card
// in one version and the lines it must come out as in the other.
type conversionCase struct {
	name   string
	target string
	source []string
	want   []string
}

func oppositeVCardVersion(target string) string {
	if target == "3.0" {
		return "4.0"
	}
	return "3.0"
}

func runConversionCases(t *testing.T, cases []conversionCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := convertVCardVersion(buildVCard(oppositeVCardVersion(tc.target), tc.source...), tc.target)
			if !ok {
				t.Fatalf("convertVCardVersion(%q) refused to convert", tc.source)
			}
			if want := buildVCard(tc.target, tc.want...); got != want {
				t.Errorf("convertVCardVersion() =\n%q\nwant\n%q", got, want)
			}
		})
	}
}

// assertConversionRoundTrip converts card to the other version and back and
// requires the card it started as.
func assertConversionRoundTrip(t *testing.T, version string, lines ...string) {
	t.Helper()
	card := buildVCard(version, lines...)
	there, ok := convertVCardVersion(card, oppositeVCardVersion(version))
	if !ok {
		t.Fatalf("converting %q to %s was refused", lines, oppositeVCardVersion(version))
	}
	back, ok := convertVCardVersion(there, version)
	if !ok {
		t.Fatalf("converting back to %s was refused:\n%s", version, there)
	}
	if back != card {
		t.Errorf("round trip through %s =\n%q\nwant\n%q\nvia\n%q", oppositeVCardVersion(version), back, card, there)
	}
}

func longestLineOctets(card string) int {
	longest := 0
	for _, line := range strings.Split(card, "\r\n") {
		longest = max(longest, len(line))
	}
	return longest
}

// convertVCardVersion runs convertVCardVersionContext without a request to
// answer, reporting false for the CARDDAV:supported-address-data-conversion
// precondition. Background is never cancelled, so refusal is the only error.
func convertVCardVersion(raw, target string) (string, bool) {
	converted, err := convertVCardVersionContext(context.Background(), raw, target)
	return converted, err == nil
}

// filterPropfindResponseNoCancel filters under a context that is never
// cancelled, where filterPropfindResponse cannot fail.
func filterPropfindResponseNoCancel(resp response, req *propfindRequest) response {
	filtered, err := filterPropfindResponse(context.Background(), resp, req)
	if err != nil {
		panic(err)
	}
	return filtered
}

func filterAddressObjectPropfindResponseNoCancel(resp response, req *propfindRequest) response {
	filtered, err := filterAddressObjectPropfindResponse(context.Background(), resp, req)
	if err != nil {
		panic(err)
	}
	return filtered
}
