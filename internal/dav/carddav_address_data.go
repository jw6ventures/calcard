package dav

import (
	"context"
	"errors"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
)

func validateAddressDataRequest(query *addressDataQuery) error {
	if query == nil {
		return nil
	}
	contentType := strings.ToLower(strings.TrimSpace(query.ContentType))
	version := strings.TrimSpace(query.Version)
	if contentType != "" && contentType != "text/vcard" {
		return errors.New("unsupported address-data type")
	}
	if version != "" && version != "3.0" && version != "4.0" {
		return errors.New("unsupported address-data version")
	}
	return nil
}

func filterVCardData(raw string, query *addressDataQuery) string {
	if query == nil || query.AllProp != nil || len(query.Prop) == 0 {
		return raw
	}

	type selEntry struct {
		name    string
		noValue string
	}
	entries := make([]selEntry, 0, len(query.Prop))
	for _, prop := range query.Prop {
		entries = append(entries, selEntry{
			name:    strings.ToUpper(strings.TrimSpace(prop.Name)),
			noValue: strings.ToLower(strings.TrimSpace(prop.NoValue)),
		})
	}

	out := make([]string, 0, 16)
	for _, text := range vcard.ContentLines(raw) {
		text = strings.TrimSpace(text)
		if isVCardEnvelope(text) {
			out = append(out, text)
			continue
		}
		line, ok := vcard.ParseLine(text)
		if !ok {
			continue
		}
		if line.Is("VERSION") { // any group or parameters: a card must keep its VERSION
			out = append(out, text)
			continue
		}
		name := vcardLineName(line)
		matched := false
		noValue := ""
		for _, entry := range entries {
			if vcardNameMatches(name, entry.name) {
				matched = true
				noValue = entry.noValue
				break
			}
		}
		if !matched {
			continue
		}
		if noValue == "yes" {
			out = append(out, text[:len(text)-len(line.Value)]) // head and ':' exactly as written
			continue
		}
		out = append(out, text)
	}
	if len(out) == 0 {
		return raw
	}
	return strings.Join(out, "\r\n") + "\r\n"
}

func reportAddressData(report *reportRequest) *addressDataQuery {
	if report.Prop != nil && report.Prop.AddressData != nil {
		return report.Prop.AddressData
	}
	return report.AddressData
}

func effectiveAddressDataRequest(req *reportProp, topLevelAddressData *addressDataQuery) *addressDataQuery {
	if req != nil && req.AddressData != nil {
		return req.AddressData
	}
	return topLevelAddressData
}

// buildAddressObjectReportResponse builds the DAV:response a CardDAV REPORT
// gives one contact. Conversion to a requested vCard version runs under ctx, so
// a report its client abandoned or its deadline stopped converts no further.
//
// A DAV:prop that names no CARDDAV:address-data, beside no top-level one, has
// the data filtered out by finishReportResponses, so the response is built
// without it: carrying it until then would keep every stored vCard the report
// reaches alive for the whole build, and charge the multistatus byte budget for
// octets the answer never carries. Without any DAV:prop the response goes out
// as built, data included.
func (h *DavServer) buildAddressObjectReportResponse(ctx context.Context, href string, contact store.Contact, req *reportProp, topLevelAddressData *addressDataQuery) (response, error) {
	addressDataReq := effectiveAddressDataRequest(req, topLevelAddressData)
	var rawData string
	if req == nil || addressDataReq != nil {
		data, ok, err := addressDataForQuery(ctx, contact.RawVCard, addressDataReq)
		if err != nil {
			return response{}, err
		}
		if !ok {
			return response{
				Href:   href,
				Status: httpStatusNotAcceptable,
				Error:  &responseError{SupportedAddressDataConversion: &struct{}{}},
			}, nil
		}
		rawData = filterVCardData(data, addressDataReq)
	}
	propertyStatus := etagProp(contact.ETag, rawData, false)
	if req != nil && req.SupportedReportSet != nil {
		propertyStatus.Prop.SupportedReportSet = addressbookSupportedReports()
	}
	return resourceResponse(href, propertyStatus), nil
}
