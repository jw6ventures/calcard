package dav

import (
	"math"

	"github.com/jw6ventures/calcard/internal/config"
)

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

// reportBodyBatchBytes is how many octets of stored bodies one repository read
// of a REPORT may return: maxReportBodyBatchBytes, or the multistatus byte
// ceiling when that is lower. A read returns at least one body, whatever its
// size. Batches are sized by the BodySize the metadata reads give, so a
// report holds at most one batch of stored objects besides the answer it has
// built.
func (h *DavServer) reportBodyBatchBytes() int {
	_, maxBytes := h.multistatusLimits()
	return min(maxBytes, maxReportBodyBatchBytes)
}

// configuredLimit returns the positive value pick selects from the server's configuration, else fallback.
func (h *DavServer) configuredLimit(pick func(*config.Config) int, fallback int) int {
	if h != nil && h.cfg != nil {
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

func (h *DavServer) multistatusBuildLimit() int {
	maxResponses, _ := h.multistatusLimits()
	if maxResponses == math.MaxInt {
		return maxResponses
	}
	return maxResponses + 1
}

func (h *DavServer) capMultistatusResponses(responses []response) ([]response, bool) {
	buildLimit := h.multistatusBuildLimit()
	if len(responses) > buildLimit {
		return responses[:buildLimit], true
	}
	maxResponses, _ := h.multistatusLimits()
	return responses, len(responses) > maxResponses
}

func (h *DavServer) appendMultistatusResponses(responses, additions []response) []response {
	buildLimit := h.multistatusBuildLimit()
	if len(responses) >= buildLimit {
		return responses[:buildLimit]
	}
	remaining := buildLimit - len(responses)
	if len(additions) > remaining {
		additions = additions[:remaining]
	}
	return append(responses, additions...)
}

func (h *DavServer) multistatusBuildComplete(responses []response) bool {
	return len(responses) >= h.multistatusBuildLimit()
}
