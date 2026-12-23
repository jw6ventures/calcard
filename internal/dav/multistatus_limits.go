package dav

import (
	"math"
)

// reportBodyBatchBytes is how many octets of stored bodies one repository read
// of a REPORT or a calendar collection COPY or MOVE may return:
// maxReportBodyBatchBytes, or the multistatus byte ceiling when that is lower.
// A read returns at least one body, whatever its size. Batches are sized by
// the bodies' stored sizes, so a report holds at most one batch of stored
// objects besides the answer it has built.
func (h *DavServer) reportBodyBatchBytes() int {
	_, maxBytes := h.multistatusLimits()
	return min(maxBytes, maxReportBodyBatchBytes)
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
