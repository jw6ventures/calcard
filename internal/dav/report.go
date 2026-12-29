package dav

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// REPORT local names (RFC 3253, RFC 3744, RFC 4791, RFC 6352, RFC 6578).
const (
	reportNameCalendarQuery              = "calendar-query"
	reportNameCalendarMultiget           = "calendar-multiget"
	reportNameFreeBusyQuery              = "free-busy-query"
	reportNameAddressbookQuery           = "addressbook-query"
	reportNameAddressbookMultiget        = "addressbook-multiget"
	reportNameSyncCollection             = "sync-collection"
	reportNameExpandProperty             = "expand-property"
	reportNameACLPrincipalPropSet        = "acl-principal-prop-set"
	reportNamePrincipalMatch             = "principal-match"
	reportNamePrincipalPropertySearch    = "principal-property-search"
	reportNamePrincipalSearchPropertySet = "principal-search-property-set"
)

func (h *DavServer) report(w http.ResponseWriter, r *http.Request) {
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	// The deadline covers everything the report does: the queries and the
	// recurrence work, which stops when the pool built on this context sees it
	// end, not only between resources.
	if timeout := h.reportTimeout(); timeout > 0 {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		r = r.WithContext(ctx)
	}

	cleanPath := path.Clean(r.URL.Path)
	target := parsedDAVTarget(r.Context(), cleanPath)
	report, body, expandReq, ok := h.readReportRequest(w, r, cleanPath)
	if !ok || !h.validateReportRequest(w, r, &report) {
		return
	}
	h.dispatchReport(w, r, user, cleanPath, target, &report, body, expandReq)
}

// readReportRequest reads and decodes a REPORT body: the body limits, the
// permissive decode, the expand-property parse and the CalDAV grammar pass.
// It answers the request itself when it refuses the body.
func (h *DavServer) readReportRequest(w http.ResponseWriter, r *http.Request, cleanPath string) (report reportRequest, body []byte, expandReq *expandPropertyRequest, ok bool) {
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return report, nil, nil, false
	}
	if fault := h.checkReportBodyLimits(body); fault != nil {
		h.logger().Trace("Report", "rejected oversized body for %s: %v", cleanPath, fault)
		writeReportGrammarFault(w, fault)
		return report, nil, nil, false
	}
	if err := safeUnmarshalXML(body, &report); err != nil {
		h.logger().Error("Report", "invalid REPORT body for %s: %v", cleanPath, err)
		http.Error(w, "invalid REPORT body", http.StatusBadRequest)
		return report, nil, nil, false
	}
	h.logger().Trace("Report", "REPORT %s type=%s", cleanPath, report.XMLName.Local)
	if report.XMLName.Local == reportNameExpandProperty {
		expandReq, err = parseExpandPropertyRequest(body)
		if err != nil {
			http.Error(w, "invalid REPORT body", http.StatusBadRequest)
			return report, nil, nil, false
		}
	}
	// CalDAV REPORT bodies are re-read against their RFC 4791 content models
	// because the permissive decode above drops unknown fields.
	if fault := applyCalendarReportGrammar(&report, body); fault != nil {
		h.logger().Trace("Report", "rejected %s body for %s: %v", report.XMLName.Local, cleanPath, fault)
		writeReportGrammarFault(w, fault)
		return report, nil, nil, false
	}
	return report, body, expandReq, true
}

// validateReportRequest checks what a decoded REPORT asks for before it is
// dispatched: the calendar data media type, the Depth of the calendaring
// reports, the date limits and the free-busy range. It answers the request
// itself when it refuses it.
func (h *DavServer) validateReportRequest(w http.ResponseWriter, r *http.Request, report *reportRequest) bool {
	if report.XMLName.Local == reportNameCalendarQuery || report.XMLName.Local == reportNameCalendarMultiget {
		if !supportedCalendarDataRequest(reportCalendarData(report)) {
			// RFC 4791 §7.8.5 and §7.9.4; §1.3 makes it a 403, because no
			// resubmission of the same request can make the server return a
			// media type it does not serve.
			writeCalDAVError(w, http.StatusForbidden, conditionSupportedCalendarData)
			return false
		}
	}
	// RFC 4791 §7.8 and §7.10 both process a request carrying no Depth header as
	// Depth: 0, and RFC 4918 §10.2 fixes the three legal values.
	if report.XMLName.Local == reportNameCalendarQuery || report.XMLName.Local == reportNameFreeBusyQuery {
		if _, ok := reportDepth(r); !ok {
			http.Error(w, "invalid Depth header", http.StatusBadRequest)
			return false
		}
	}
	// RFC 4791 §7.8 and §7.9 bound the range a report may ask about by the
	// CALDAV:min-date-time and CALDAV:max-date-time of the collections it
	// targets. §1.3 puts a precondition failure at 403: no resubmission of the
	// same range can bring it inside a limit the server does not move.
	if condition := reportTimeRangeDateLimitFault(report.Filter, report.TimeRange, reportCalendarData(report)); condition != "" {
		writeCalDAVError(w, http.StatusForbidden, condition)
		return false
	}
	// The §9.11 grammar already required exactly one CALDAV:time-range, but its
	// bounds still have to be usable. Checked here, before dispatch, so every
	// calendar type -- including the virtual birthday collection -- is covered
	// by the single guard rather than reading a whole collection first.
	if report.XMLName.Local == reportNameFreeBusyQuery && !freeBusyHasTimeRange(report.TimeRange) {
		http.Error(w, "time-range required", http.StatusBadRequest)
		return false
	}
	return true
}

// dispatchReport hands a validated REPORT to whatever answers it: an
// extension's report handler, the ACL reports, expand-property, or the
// calendar or address book path its Request-URI names.
func (h *DavServer) dispatchReport(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, target davTarget, report *reportRequest, body []byte, expandReq *expandPropertyRequest) {
	if handler, ok := h.davRegistry().reportHandler(cleanPath, report.XMLName.Local); ok {
		// The callback may change the bytes in place; traffic capture
		// records the same bytes after this returns, so it gets a copy then.
		if bodySharedWithCapture(r) {
			body = bytes.Clone(body)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		if handler(w, r, RequestContext{
			Context:    r.Context(),
			User:       user,
			Request:    r,
			Path:       cleanPath,
			Body:       body,
			ReportName: report.XMLName.Local,
		}) {
			return
		}
	}
	if isACLReport(report.XMLName.Local) {
		h.reportACL(w, r, user, cleanPath, body)
		return
	}

	// RFC 3253 §3.8 defines expand-property over any resource, and its report
	// is the same on all of them: the properties the body names, with each
	// href-valued one expanded. One path serves every target.
	if report.XMLName.Local == reportNameExpandProperty {
		h.reportExpandProperty(w, r, user, cleanPath, expandReq)
		return
	}

	if report.XMLName.Local == reportNameCalendarQuery || report.XMLName.Local == reportNameCalendarMultiget {
		// RFC 4791 §7: both reports are supported on calendar object resources
		// as well as on calendar collections, so only a target outside the
		// calendar namespace is refused here. RFC 4791 §7.2 leaves them optional
		// on an ordinary collection and RFC 3253 §3.6 spells the decline:
		// DAV:supported-report under a top-level DAV:error.
		if !strings.HasPrefix(cleanPath, calendarPrefix+"/") {
			writeDAVError(w, http.StatusForbidden, conditionSupportedReport)
			return
		}
	}

	if report.XMLName.Local == reportNameFreeBusyQuery {
		if target.Domain == davPathCalendar && target.Resource {
			http.Error(w, "free-busy-query not allowed on calendar object resources", http.StatusForbidden)
			return
		}
	}

	if strings.HasPrefix(cleanPath, calendarPrefix+"/") {
		h.reportCalendar(w, r, user, cleanPath, target, report)
		return
	}

	if strings.HasPrefix(cleanPath, addressBookPrefix+"/") {
		h.reportAddressBook(w, r, user, cleanPath, target, report)
		return
	}

	http.Error(w, "unsupported REPORT path", http.StatusBadRequest)
}

func (h *DavServer) reportCalendar(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, target davTarget, report *reportRequest) {
	reportName := report.XMLName.Local
	// RFC 4791 §7 makes calendar-query and calendar-multiget available on
	// calendar object resources, so those are the object-target reports served
	// here. DAV:expand-property is advertised there too and answered before
	// this path, by the one implementation that serves every resource kind.
	resourceName := ""
	if target.Domain == davPathCalendar && target.Resource {
		switch reportName {
		case reportNameCalendarQuery, reportNameCalendarMultiget:
			resourceName = target.ResourceName
		default:
			writeDAVError(w, http.StatusForbidden, conditionSupportedReport)
			return
		}
	}
	if !target.Valid || target.Domain != davPathCalendar || target.CollectionSegment == "" {
		http.Error(w, "invalid calendar path", http.StatusBadRequest)
		return
	}
	if resourceName != "" && reportName == reportNameCalendarMultiget {
		if len(report.Hrefs) != 1 {
			http.Error(w, "calendar-multiget href must identify the request resource", http.StatusBadRequest)
			return
		}
	}
	calID, ok, err := h.resolveCalendarID(r.Context(), user, target.CollectionSegment)
	if err != nil {
		h.writeReportCollectionResolveError(w, r, reportName, "calendar", cleanPath, err)
		return
	}
	if !ok {
		http.Error(w, "invalid calendar id", http.StatusBadRequest)
		return
	}
	if resourceName != "" && reportName == reportNameCalendarMultiget {
		if !h.requireMultigetHrefIdentifiesResource(w, r, user, calID, resourceName, report) {
			return
		}
	}

	if calID == birthdayCalendarID {
		h.reportBirthdayCalendar(w, r, user, cleanPath, resourceName, report)
		return
	}

	loadPrivilege := "read"
	if reportName == reportNameFreeBusyQuery {
		loadPrivilege = "read-free-busy"
	}
	cal, err := h.loadCalendarWithPrivilege(r.Context(), user, calID, cleanPath, loadPrivilege)
	if err != nil {
		h.writeReportCollectionLoadError(w, r, reportName, "calendar", cleanPath, loadPrivilege, reportName == reportNameFreeBusyQuery, err)
		return
	}
	responsePath := requestCollectionHref(cleanPath)
	if reportExcludedByDepth(r, report, resourceName) {
		h.writeReportMultiStatus(w, r, reportName, nil, "")
		return
	}
	if reportName == reportNameFreeBusyQuery {
		h.answerFreeBusy(w, r, report, func() (string, error) {
			return h.freeBusyQuery(r.Context(), user, cal, report.TimeRange)
		})
		return
	}
	answer, err := h.calendarReportResponses(r.Context(), user, cal, aclutil.PrincipalHref(user.ID), responsePath, resourceName, report, r)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "calendar object not found", http.StatusNotFound)
			return
		}
		h.writeReportFailure(w, r, reportName, err)
		return
	}
	h.writeReportAnswer(w, r, reportName, answer)
}

// writeReportCollectionResolveError answers a failure to resolve the
// collection segment a REPORT's Request-URI names; label is "calendar" or
// "address book".
func (h *DavServer) writeReportCollectionResolveError(w http.ResponseWriter, r *http.Request, reportName, label, cleanPath string, err error) {
	if isAmbiguousCollection(err) {
		http.Error(w, "ambiguous "+label+" path", http.StatusConflict)
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, label+" not found", http.StatusNotFound)
		return
	}
	if h.answerInterruptedReport(w, r, reportName, err) {
		return
	}
	h.logger().Error("Report", "failed to resolve %s for %s: %v", label, cleanPath, err)
	writeServerFailure(w, err, "failed to resolve "+label)
}

// writeReportCollectionLoadError answers a failure to load a REPORT's
// collection under privilege. concealRefusal answers a refusal as for an
// absent collection (free-busy-query, RFC 4791 §6.1.1) rather than naming
// the privilege.
func (h *DavServer) writeReportCollectionLoadError(w http.ResponseWriter, r *http.Request, reportName, label, cleanPath, privilege string, concealRefusal bool, err error) {
	if !collectionLoadRefused(err) && h.answerInterruptedReport(w, r, reportName, err) {
		return
	}
	if concealRefusal {
		_ = writePrivilegeRequirementError(w, requirePrivatePrivilegeAt(err, cleanPath, privilege))
		return
	}
	if isPrivilegeRefusal(err) {
		writeNeedPrivileges(w, cleanPath, privilege)
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, label+" not found", http.StatusNotFound)
		return
	}
	h.logger().Error("Report", "failed to load %s for %s: %v", label, cleanPath, err)
	writeServerFailure(w, err, "failed to load "+label)
}

// answerFreeBusy answers a free-busy-query (RFC 4791 §7.10) with the
// VFREEBUSY compute derives. Out of Depth reach the report publishes nothing,
// so the collection is not read at all and §7.10's empty VFREEBUSY is
// answered; a budget this request cannot spend must not refuse it either.
func (h *DavServer) answerFreeBusy(w http.ResponseWriter, r *http.Request, report *reportRequest, compute func() (string, error)) {
	var body string
	if reportScopeIsCollectionOnly(r) {
		body = newFreeBusyAccumulator(report.TimeRange).text()
	} else {
		var err error
		if body, err = compute(); err != nil {
			h.writeReportFailure(w, r, report.XMLName.Local, err)
			return
		}
	}
	if h.reportDeadlineExpired(w, r, report.XMLName.Local) || !h.requireRequestPreconditions(w, r) {
		return
	}
	w.Header().Set("Content-Type", "text/calendar")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, body)
}

// requireMultigetHrefIdentifiesResource checks that a calendar-multiget run
// against a calendar object resource names that resource with its one href,
// and answers the request itself when it does not.
func (h *DavServer) requireMultigetHrefIdentifiesResource(w http.ResponseWriter, r *http.Request, user *store.User, calID int64, resourceName string, report *reportRequest) bool {
	equivalent, err := h.calendarMultigetHrefIdentifiesResource(r, user, calID, resourceName, report.Hrefs[0])
	if err != nil {
		if h.answerInterruptedReport(w, r, report.XMLName.Local, err) {
			return false
		}
		writeServerFailure(w, err, "failed to resolve calendar-multiget href")
		return false
	}
	if !equivalent {
		http.Error(w, "calendar-multiget href must identify the request resource", http.StatusBadRequest)
		return false
	}
	return true
}

// writeReportMultiStatus answers a REPORT and records what it answered with.
// A REPORT that returns fewer responses than the client expected is otherwise
// indistinguishable in the log from one the client mishandled, and the report
// name and response count are what separate the two. A report reaches it only
// once it has its answer, which is where its preconditions are evaluated.
func (h *DavServer) writeReportMultiStatus(w http.ResponseWriter, r *http.Request, reportName string, responses []response, syncToken string) {
	if h.reportDeadlineExpired(w, r, reportName) || !h.requireRequestPreconditions(w, r) {
		return
	}
	h.logger().Debug("Report", "%s %s returned %d responses", reportName, r.URL.Path, len(responses))
	h.writeBoundedMultiStatus(w, newMultistatus(responses, syncToken))
}

// reportAnswer is what a collection REPORT answers with. encoded, when set, is
// the multistatus already encoded under the byte ceiling: a sync-collection
// page is encoded to learn whether it fits, and is written from that encoding
// rather than encoded a second time.
type reportAnswer struct {
	responses []response
	syncToken string
	encoded   []byte
}

// writeReportAnswer answers a collection REPORT, from its encoding when it
// carries one.
func (h *DavServer) writeReportAnswer(w http.ResponseWriter, r *http.Request, reportName string, answer reportAnswer) {
	if answer.encoded == nil {
		// writeReportMultiStatus checks the deadline itself.
		h.writeReportMultiStatus(w, r, reportName, answer.responses, answer.syncToken)
		return
	}
	if h.reportDeadlineExpired(w, r, reportName) || !h.requireRequestPreconditions(w, r) {
		return
	}
	h.logger().Debug("Report", "%s %s returned %d responses", reportName, r.URL.Path, len(answer.responses))
	startXML(w, http.StatusMultiStatus)
	_, _ = w.Write(answer.encoded)
}

// writeReportFailure records a refused REPORT under the same component tag the
// answered ones use, so a client that received no responses and one that
// received a refusal are told apart in the log.
func (h *DavServer) writeReportFailure(w http.ResponseWriter, r *http.Request, reportName string, err error) {
	if h.answerInterruptedReport(w, r, reportName, err) {
		return
	}
	h.logger().Error("Report", "%s failed for %s: %v", reportName, r.URL.Path, err)
	writeReportError(w, err)
}

// reportTimeout is how long one REPORT may run, zero for no limit.
func (h *DavServer) reportTimeout() time.Duration {
	if h.cfg == nil {
		return 0
	}
	return h.cfg.DAV.ReportTimeout
}

// answerInterruptedReport answers a REPORT that stopped because its context
// ended, and reports whether it did.
//
// net/http ends a request's context with context.Canceled when the client goes
// away. Nobody reads that answer, so the status only records why the report
// stopped, and only the cancellation itself is not the server's failure: one
// that merely coincided with the client leaving is still logged as the failure
// it is.
//
// The deadline report derives ends it with context.DeadlineExceeded instead.
// The client is still waiting on a report the server will not finish, so it is
// owed the answer the report gives a request it will not compute in full:
// DAV:number-of-matches-within-limits, or 507 for the two multiget reports,
// which answer their href limit so. sync-collection is answered the same way rather
// than as a truncated page (RFC 6578 §3.6): a page cut by time can hold no
// change at all, and a client given a continuation token that makes no
// progress asks again forever.
func (h *DavServer) answerInterruptedReport(w http.ResponseWriter, r *http.Request, reportName string, err error) bool {
	switch cause := r.Context().Err(); {
	case errors.Is(cause, context.Canceled):
		if errors.Is(err, context.Canceled) || store.IsQueryCanceled(err) {
			h.logger().Debug("Report", "%s abandoned by the client for %s: %v", reportName, r.URL.Path, err)
		} else {
			h.logger().Error("Report", "%s failed for %s after the client left: %v", reportName, r.URL.Path, err)
		}
		w.WriteHeader(statusClientClosedRequest)
		return true
	case errors.Is(cause, context.DeadlineExceeded):
		if err != nil && !isDeadlineSymptom(err) {
			return false
		}
		h.logger().Error("Report", "%s for %s stopped at its %s deadline: %v", reportName, r.URL.Path, h.reportTimeout(), cause)
		writeReportDeadlineExceeded(w, reportName)
		return true
	}
	return false
}

// isDeadlineSymptom reports whether err is what a report that ran past its
// deadline meets: the context's own error, the database cancelling a query for
// it, a recurrence expansion refused work by a pool whose context ended, or the
// postcondition error a report that owes the whole range turns that refusal
// into (free-busy-query).
func isDeadlineSymptom(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || store.IsQueryCanceled(err) ||
		errors.Is(err, ical.ErrRecurrenceExpansionLimit) || errors.Is(err, errNumberOfMatchesExceeded)
}

// writeReportDeadlineExceeded answers a REPORT stopped by its deadline.
func writeReportDeadlineExceeded(w http.ResponseWriter, reportName string) {
	if reportName == reportNameCalendarMultiget || reportName == reportNameAddressbookMultiget {
		writeInsufficientStorage(w)
		return
	}
	writeNumberOfMatchesWithinLimits(w)
}

// reportDeadlineExpired answers a REPORT whose deadline passed while it was
// being answered, whether or not anything it ran reported an error: work the
// deadline stopped is answered as unsettled, which is no error, so the report
// that built its answer from it must not be written as a complete one.
func (h *DavServer) reportDeadlineExpired(w http.ResponseWriter, r *http.Request, reportName string) bool {
	if !errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		return false
	}
	return h.answerInterruptedReport(w, r, reportName, nil)
}

// collectionLoadRefused reports whether loading a report's collection failed
// with an answer for the client -- absent, or not theirs to read -- rather
// than a failure of the server's.
func collectionLoadRefused(err error) bool {
	return errors.Is(err, store.ErrNotFound) || isPrivilegeRefusal(err)
}

// statusClientClosedRequest is the nonstandard 499 proxies such as nginx log
// for a request the client closed before it was answered.
const statusClientClosedRequest = 499

// writeReportError answers a failed REPORT. The sentinels are shared by the
// calendar, birthday and address book paths, so the mapping from one to its
// status and condition lives in one place; a caller with an answer of its own
// for a given failure handles that failure before delegating here.
func writeReportError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errNumberOfMatchesExceeded):
		writeNumberOfMatchesWithinLimits(w)
	case errors.Is(err, errTooManyHrefs), errors.Is(err, errTooManyCandidateRows), errors.Is(err, errMultistatusTooLarge):
		writeInsufficientStorage(w)
	case errors.Is(err, errUnsupportedReport):
		writeDAVError(w, http.StatusForbidden, conditionSupportedReport)
	case errors.Is(err, errInvalidSyncToken):
		writeDAVError(w, http.StatusForbidden, "valid-sync-token")
	default:
		// The message is fixed rather than taken from err, which carries
		// storage and query detail a client has no business reading.
		writeServerFailure(w, err, "failed to build report response")
	}
}

func (h *DavServer) calendarMultigetHrefIdentifiesResource(r *http.Request, user *store.User, calendarID int64, resourceName, href string) (bool, error) {
	ctx := r.Context()
	resolved, matched := h.resolveCalendarHrefForRequest(href, r)
	if !matched {
		return false, nil
	}
	hrefCalendarID, matched, err := h.resolveCalendarID(ctx, user, resolved.Segment)
	if err != nil {
		if collectionSegmentUnresolved(err) {
			return false, nil
		}
		return false, err
	}
	if !matched || hrefCalendarID != calendarID {
		return false, nil
	}
	name, err := h.resolveMemberName(ctx, davPathCalendar, calendarID, resolved.MemberSegment)
	return err == nil && name == resourceName, err
}

func (h *DavServer) reportAddressBook(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, target davTarget, report *reportRequest) {
	reportName := report.XMLName.Local
	// An empty Depth is no legal value (RFC 4918 §10.2), so it counts as absent.
	hasDepth := strings.TrimSpace(r.Header.Get("Depth")) != ""
	_, depthValid := reportDepth(r)
	if reportName == reportNameAddressbookQuery && report.CardFilter == nil {
		http.Error(w, "filter required", http.StatusBadRequest)
		return
	}
	if reportName == reportNameAddressbookMultiget {
		// RFC 6352 §8.7 has clients send Depth: 0, but its own example and
		// Thunderbird send Depth: 1. The hrefs alone set the scope, so any legal
		// Depth, or none, is accepted.
		if !depthValid {
			http.Error(w, "invalid Depth header", http.StatusBadRequest)
			return
		}
		if len(report.Hrefs) == 0 {
			http.Error(w, "href required", http.StatusBadRequest)
			return
		}
	}
	if !h.validateAddressBookReportBody(w, report) {
		return
	}

	if !target.Valid || target.Domain != davPathAddressBook || target.CollectionSegment == "" {
		http.Error(w, "invalid address book path", http.StatusBadRequest)
		return
	}
	bookID, ok, err := h.resolveAddressBookID(r.Context(), user, target.CollectionSegment)
	if err != nil {
		h.writeReportCollectionResolveError(w, r, reportName, "address book", cleanPath, err)
		return
	}
	if !ok {
		http.Error(w, "invalid address book id", http.StatusBadRequest)
		return
	}
	if target.Resource {
		switch reportName {
		case reportNameAddressbookMultiget:
		case reportNameAddressbookQuery:
			// 403 precedes the Depth-required 400 below: an object resource
			// queried without Depth is refused as an object target first.
			if !hasDepth {
				http.Error(w, "REPORT not allowed on address book object resources", http.StatusForbidden)
				return
			}
		default:
			// RFC 3253 §3.6 spells the decline of a report a resource does not
			// support: DAV:supported-report under a top-level DAV:error, the
			// same answer the calendar path above gives.
			writeDAVError(w, http.StatusForbidden, conditionSupportedReport)
			return
		}
	}
	if reportName == reportNameAddressbookQuery && !hasDepth {
		http.Error(w, "Depth header required", http.StatusBadRequest)
		return
	}
	if reportName == reportNameAddressbookQuery && !depthValid {
		http.Error(w, "invalid Depth header", http.StatusBadRequest)
		return
	}

	book, err := h.loadAddressBookWithPrivilege(r.Context(), user, bookID, cleanPath, "read")
	if err != nil {
		h.writeReportCollectionLoadError(w, r, reportName, "address book", cleanPath, "read", false, err)
		return
	}
	// Depth:0 on a collection for addressbook-query means only the collection
	// itself, not its children — return empty multistatus after access checks.
	if reportName == reportNameAddressbookQuery && !target.Resource && reportScopeIsCollectionOnly(r) {
		h.writeReportMultiStatus(w, r, reportName, nil, "")
		return
	}
	answer, err := h.addressBookReportResponses(r.Context(), user, book, aclutil.PrincipalHref(user.ID), cleanPath, report, r)
	if err != nil {
		h.writeReportFailure(w, r, reportName, err)
		return
	}
	h.writeReportAnswer(w, r, reportName, answer)
}

// validateAddressBookReportBody checks the address-data selections and the
// filter of an address book REPORT. It answers the request itself when it refuses one.
func (h *DavServer) validateAddressBookReportBody(w http.ResponseWriter, report *reportRequest) bool {
	if err := validateAddressDataRequest(report.AddressData); err != nil {
		writeCardDAVPrecondition(w, http.StatusUnsupportedMediaType, conditionSupportedAddressData)
		return false
	}
	if report.Prop != nil {
		if err := validateAddressDataRequest(report.Prop.AddressData); err != nil {
			writeCardDAVPrecondition(w, http.StatusUnsupportedMediaType, conditionSupportedAddressData)
			return false
		}
	}
	if err := validateCardFilter(report.CardFilter); err != nil {
		if errors.Is(err, errUnsupportedCardCollation) {
			writeCardDAVPrecondition(w, http.StatusNotImplemented, conditionSupportedCollation)
		} else {
			writeCardDAVPrecondition(w, http.StatusBadRequest, conditionSupportedFilter)
		}
		return false
	}
	return true
}

// reportScopeIsCollectionOnly reports whether the REPORT's Depth reaches the
// Request-URI alone: Depth: 0, or the calendaring default when the header is
// absent (reportDepth).
func reportScopeIsCollectionOnly(r *http.Request) bool {
	depth, ok := reportDepth(r)
	return ok && depth == "0"
}

// reportExcludedByDepth reports whether the Depth header puts every candidate
// resource out of a calendar-query's reach. A calendar collection is not
// itself a calendar object resource, so Depth: 0 on one -- the default when
// the header is absent -- considers the collection alone and matches nothing.
// An object-resource Request-URI has no members, so Depth never narrows it.
// free-busy-query reads Depth the same way (RFC 4791 §7.10), in answerFreeBusy.
func reportExcludedByDepth(r *http.Request, report *reportRequest, targetResource string) bool {
	return report.XMLName.Local == reportNameCalendarQuery && targetResource == "" && reportScopeIsCollectionOnly(r)
}

// reportDepth reads the Depth a calendaring REPORT is scoped by. RFC 4791 §7.8
// and §7.10 both process a request carrying no Depth header as Depth: 0, which
// is the opposite of the RFC 4918 §9.1 PROPFIND default and reaches the
// Request-URI alone. RFC 4918 §10.2 fixes the three legal values, matched
// without regard to case as RFC 5234 §2.3 reads a quoted string, so anything
// else is a malformed request rather than a value to guess at.
func reportDepth(r *http.Request) (string, bool) {
	depth := strings.ToLower(strings.TrimSpace(r.Header.Get("Depth")))
	switch depth {
	case "":
		return "0", true
	case "0", "1", depthInfinity:
		return depth, true
	default:
		return "", false
	}
}
