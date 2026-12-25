package dav

// calendarObjectSupportedReports is the DAV:supported-report-set of a calendar
// object resource. RFC 4791 §7 requires the calendaring reports to be advertised
// there as well as on collections, and the set lists exactly the reports that
// resource serves, including DAV:expand-property. free-busy-query is refused
// on an object resource by §7.10, and sync-collection is a collection report.
func calendarObjectSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{CalendarMultiGet: &struct{}{}}},
			{Report: reportType{CalendarQuery: &struct{}{}}},
			{Report: reportType{ExpandProperty: &struct{}{}}},
		}, aclResourceSupportedReports()...),
	}
}

func calendarSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{CalendarMultiGet: &struct{}{}}},
			{Report: reportType{CalendarQuery: &struct{}{}}},
			{Report: reportType{FreeBusyQuery: &struct{}{}}},
			{Report: reportType{SyncCollection: &struct{}{}}},
			{Report: reportType{ExpandProperty: &struct{}{}}},
		}, aclCollectionSupportedReports()...),
	}
}

func addressbookSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{AddressbookMultiGet: &struct{}{}}},
			{Report: reportType{AddressbookQuery: &struct{}{}}},
			{Report: reportType{SyncCollection: &struct{}{}}},
			{Report: reportType{ExpandProperty: &struct{}{}}},
		}, aclCollectionSupportedReports()...),
	}
}

func addressbookObjectSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{AddressbookMultiGet: &struct{}{}}},
			{Report: reportType{AddressbookQuery: &struct{}{}}},
			{Report: reportType{ExpandProperty: &struct{}{}}},
		}, aclResourceSupportedReports()...),
	}
}

func combinedSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{CalendarMultiGet: &struct{}{}}},
			{Report: reportType{CalendarQuery: &struct{}{}}},
			{Report: reportType{AddressbookMultiGet: &struct{}{}}},
			{Report: reportType{AddressbookQuery: &struct{}{}}},
			{Report: reportType{SyncCollection: &struct{}{}}},
			{Report: reportType{ExpandProperty: &struct{}{}}},
		}, aclCollectionSupportedReports()...),
	}
}

func aclResourceSupportedReports() []supportedReport {
	return []supportedReport{
		{Report: reportType{ACLPrincipalPropSet: &struct{}{}}},
		{Report: reportType{PrincipalPropertySearch: &struct{}{}}},
	}
}

func aclCollectionSupportedReports() []supportedReport {
	return []supportedReport{
		{Report: reportType{ACLPrincipalPropSet: &struct{}{}}},
		{Report: reportType{PrincipalMatch: &struct{}{}}},
		{Report: reportType{PrincipalPropertySearch: &struct{}{}}},
	}
}

func principalCollectionSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{ExpandProperty: &struct{}{}}},
			{Report: reportType{PrincipalSearchPropertySet: &struct{}{}}},
		}, aclCollectionSupportedReports()...),
	}
}

func principalSupportedReports() *supportedReportSet {
	return &supportedReportSet{
		Reports: append([]supportedReport{
			{Report: reportType{ExpandProperty: &struct{}{}}},
		}, aclResourceSupportedReports()...),
	}
}
