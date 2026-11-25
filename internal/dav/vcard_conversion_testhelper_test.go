package dav

import (
	"context"
	"errors"
	"testing"
)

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

// TestAddressDataPropertySelectionStopsOnCancelledRequest covers the REPORT
// property-selection path: a CARDDAV:address-data conversion whose request was
// cancelled must surface the context's error rather than a converted body or
// the RFC 6352 §8.7 supported-address-data-conversion 406.
func TestAddressDataPropertySelectionStopsOnCancelledRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	lines := make([]string, 0, 4*vcardConversionCheckInterval)
	for range cap(lines) {
		lines = append(lines, "NOTE:line")
	}
	raw := buildVCard("3.0", append([]string{"FN:x", "N:x;;;;"}, lines...)...)
	resp := response{Href: "/dav/addressbooks/1/a.vcf", Propstat: []propstat{{Prop: prop{AddressData: cdataString(raw)}, Status: httpStatusOK}}}
	req := &propfindRequest{Prop: &propfindPropQuery{AddressData: &addressDataQuery{Version: "4.0"}}}

	got, err := filterPropfindResponse(ctx, resp, req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("filterPropfindResponse() error = %v, want context.Canceled (status %q)", err, got.Status)
	}
	if got.Status == httpStatusNotAcceptable || len(got.Propstat) != 0 {
		t.Fatalf("cancelled conversion produced a response: %+v", got)
	}

	data, ok, err := addressDataForQuery(ctx, raw, req.Prop.AddressData)
	if !errors.Is(err, context.Canceled) || ok || data != "" {
		t.Fatalf("addressDataForQuery() = %d bytes, %v, %v; want context.Canceled", len(data), ok, err)
	}
}
