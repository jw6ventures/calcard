package dav

import "github.com/jw6ventures/calcard/internal/config"

const (
	defaultMaxMultistatusResponses = 10000
	defaultMaxMultistatusBytes     = 67108864
	defaultMaxReportCandidateRows  = 50000
	defaultMaxMultigetHrefs        = 5000
	multistatusPageSize            = 256
	// maxReportBodyBatchBytes bounds the stored bodies one repository read of
	// a REPORT returns (reportBodyBatchBytes), whatever the row count: a
	// page of rows each near the resource size limit would otherwise be read
	// whole before any of it is charged to the multistatus byte budget.
	maxReportBodyBatchBytes = 4 << 20
)

// maxACLEntries is how many distinct (principal, grant or deny, privilege)
// entries one ACL request may store on a resource. DAV:acl lists a
// collection's entries again on each of its members, so their number
// multiplies by the member count. Hundreds of principals with a few
// privileges each fit.
const maxACLEntries = 1000

// maxACLEntriesPerRead bounds the ACL entries one read of a page of members
// returns, past which the page's ACLs are read in several: members may each
// store an ACL of maxACLEntries. A page of members with a few entries each
// is read at once.
const maxACLEntriesPerRead = 16 * maxACLEntries

// maxLockOwnerOctets bounds the DAV:owner a lock stores, in the octets it
// takes once escaped: DAV:lockdiscovery sends it to everyone who can read the
// lock's root. Clients send a name or an address.
const maxLockOwnerOctets = 2 << 10

const (
	defaultMaxFilterElements        = 100
	defaultMaxReportElementDepth    = 20
	defaultMaxCardDAVQueryBytes     = 65536
	defaultMaxAddressDataProperties = 100
)

// defaultMaxRequestedProperties sits an order of magnitude above the few
// dozen properties the most thorough client discovery asks for at once.
const defaultMaxRequestedProperties = 1000

// reportWorkBudget bounds the recurrence and observance work every evaluation and
// reading of one REPORT may spend together, on top of each evaluation's own per-call
// cap inside ical. Resources whose zones each cost millions of units to follow end
// the REPORT at the budget instead of running for tens of seconds; ordinary
// calendars, whose resources share their zone's rules, are answered exactly. The
// UI's events listing (eventsJSONWorkBudget) is sized the same.
const reportWorkBudget = 20_000_000

// configuredLimit returns the positive value pick selects from the server's configuration, else fallback.
func (h *DavServer) configuredLimit(pick func(*config.Config) int, fallback int) int {
	if h.cfg != nil {
		if v := pick(h.cfg); v > 0 {
			return v
		}
	}
	return fallback
}

// multistatusLimits returns the configured multistatus response and byte ceilings, each defaulted when unset.
func (h *DavServer) multistatusLimits() (maxResponses, maxBytes int) {
	return h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxMultistatusResponses }, defaultMaxMultistatusResponses),
		h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxMultistatusBytes }, defaultMaxMultistatusBytes)
}

// maxReportResponses is the number of DAV:response elements one report may
// return, the count DAV:number-of-matches-within-limits measures against.
func (h *DavServer) maxReportResponses() int {
	maxResponses, _ := h.multistatusLimits()
	return maxResponses
}

// reportCandidateRowLimit is how many stored resources one report will read and
// parse while looking for matches. A filter matching nothing costs the same
// work per row as one matching everything, so the row budget is what bounds a
// report whose response count never grows.
func (h *DavServer) reportCandidateRowLimit() int {
	return h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxReportCandidateRows }, defaultMaxReportCandidateRows)
}

// multigetHrefLimit is how many DAV:href elements one multiget may carry. It is
// capped by the response limit as well, since every href owes a DAV:response
// and a report cannot answer more responses than it may return.
func (h *DavServer) multigetHrefLimit() int {
	return min(h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxMultigetHrefs }, defaultMaxMultigetHrefs), h.maxReportResponses())
}

func (h *DavServer) requestedPropertyLimit() int {
	return h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxRequestedProperties }, defaultMaxRequestedProperties)
}

func (h *DavServer) cardDAVQueryLimits() (int, int) {
	return h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxCardDAVQueryBytes }, defaultMaxCardDAVQueryBytes),
		h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxAddressDataProperties }, defaultMaxAddressDataProperties)
}

func (h *DavServer) reportElementDepthLimit() int {
	return h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxReportElementDepth }, defaultMaxReportElementDepth)
}

func (h *DavServer) filterElementLimit() int {
	return h.configuredLimit(func(c *config.Config) int { return c.DAV.MaxFilterElements }, defaultMaxFilterElements)
}
