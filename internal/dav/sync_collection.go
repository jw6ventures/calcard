package dav

import (
	"encoding/xml"
	"errors"
	"fmt"
	"time"
)

// syncPageLimit is how many changes one sync-collection page reports: what the
// response ceiling leaves beside the one DAV:response naming the collection,
// within the candidate-row budget, and within the client's DAV:limit.
func (h *DavServer) syncPageLimit(limit *syncCollectionLimit) (int, error) {
	pageLimit := min(h.maxReportResponses()-1, h.reportCandidateRowLimit())
	if limit != nil {
		// RFC 6578 §3.7: a server that cannot truncate at or below the count
		// the client asked for fails with DAV:number-of-matches-within-limits.
		// A page of no changes cannot move the client's token forward, so no
		// count below one can be honored.
		if limit.NResults < 1 {
			return 0, errNumberOfMatchesExceeded
		}
		pageLimit = min(pageLimit, limit.NResults)
	}
	if pageLimit < 1 {
		return 0, errMultistatusTooLarge
	}
	return pageLimit, nil
}

// syncTruncationMarker is the DAV:response RFC 6578 §3.6 places on the
// Request-URI of a truncated sync-collection: 507 with the
// DAV:number-of-matches-within-limits condition. It stands in for the
// collection's own response, so the collection is named once.
func syncTruncationMarker(collectionHref string) response {
	return response{
		Href:   collectionHref,
		Status: httpStatusInsufficientStorage,
		Error:  &responseError{NumberOfMatchesWithinLimits: &struct{}{}},
	}
}

// syncPageOverflow is what a sync page's build returns once the responses it
// built passed the multistatus byte ceiling: the page cannot be encoded
// whatever follows, and it stopped there. fitted is how many responses it had
// kept within the ceiling.
type syncPageOverflow struct {
	fitted int
}

func (e *syncPageOverflow) Error() string {
	return fmt.Sprintf("sync page passes the multistatus byte ceiling after %d responses", e.fitted)
}

// fitSyncPage builds a sync-collection page small enough for the configured
// multistatus byte ceiling. The response count is bounded before the page is
// read, but its size depends on the properties and data the client asked for,
// so a page that passes the ceiling -- while it is built (syncPageOverflow)
// or once it is encoded -- is read again with fewer changes, scaled by how
// many of its responses fitted. Only a page of one change that still does not
// fit is refused outright. The page is encoded once to learn whether it fits,
// and the answer carries that encoding to be written.
func (h *DavServer) fitSyncPage(limit int, build func(limit int) ([]response, string, error)) (reportAnswer, error) {
	maxResponses, maxBytes := h.multistatusLimits()
	for {
		responses, token, err := build(limit)
		var overflow *syncPageOverflow
		if errors.As(err, &overflow) {
			if limit == 1 {
				return reportAnswer{}, errMultistatusTooLarge
			}
			limit = shrunkSyncLimit(limit, overflow.fitted)
			continue
		}
		if err != nil {
			return reportAnswer{}, err
		}
		if len(responses) > maxResponses {
			return reportAnswer{}, errMultistatusTooLarge
		}
		buf := &boundedXMLBuffer{limit: maxBytes}
		err = xml.NewEncoder(buf).Encode(newMultistatus(responses, token))
		if err == nil {
			return reportAnswer{responses: responses, syncToken: token, encoded: buf.Bytes()}, nil
		}
		if !errors.Is(err, errMultistatusTooLarge) {
			return reportAnswer{}, fmt.Errorf("encode sync page: %w", err)
		}
		if limit == 1 {
			return reportAnswer{}, errMultistatusTooLarge
		}
		fitted := multistatusResponsesWithin(responses, token, maxBytes)
		limit = shrunkSyncLimit(limit, fitted)
	}
}

// multistatusResponsesWithin reports how many of the leading responses fit
// within maxBytes in the multistatus carrying them and token. It counts the
// encoding rather than keeping it, and stops at the first response past the
// ceiling.
func multistatusResponsesWithin(responses []response, token string, maxBytes int) int {
	counter := &byteCounter{}
	encoder := xml.NewEncoder(counter)
	if err := encoder.Encode(newMultistatus(nil, token)); err != nil {
		return 0
	}
	start := xml.StartElement{Name: xml.Name{Local: "d:response"}}
	for i := range responses {
		if err := encoder.EncodeElement(responses[i], start); err != nil {
			return i
		}
		if err := encoder.Flush(); err != nil || counter.n > maxBytes {
			return i
		}
	}
	return len(responses)
}

type byteCounter struct{ n int }

func (c *byteCounter) Write(p []byte) (int, error) {
	c.n += len(p)
	return len(p), nil
}

// shrunkSyncLimit is the limit a sync page that passed the ceiling is read
// again with: one fewer, scaled to nine tenths of what fitted.
func shrunkSyncLimit(limit, fitted int) int { return max(1, min(limit-1, fitted*9/10)) }

// syncCollectionAnswer answers a sync-collection REPORT on the collection of
// kind and id, last changed at updatedAt: it checks the client's token, fits a
// page built by page within the multistatus ceiling, and checks the token
// again once the page is read.
func (h *DavServer) syncCollectionAnswer(report *reportRequest, kind string, id int64, updatedAt time.Time, page func(position syncPosition, limit int) ([]response, string, error)) (reportAnswer, error) {
	position, err := parseStoredSyncPosition(report.SyncToken, kind, id)
	if err != nil {
		return reportAnswer{}, err
	}
	if position.fresh {
		position.anchor = updatedAt
	}
	if !h.syncTokenAnswerable(position.anchor, updatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	limit, err := h.syncPageLimit(report.SyncLimit)
	if err != nil {
		return reportAnswer{}, err
	}
	answer, err := h.fitSyncPage(limit, func(limit int) ([]response, string, error) {
		return page(position, limit)
	})
	if err != nil {
		return reportAnswer{}, err
	}
	if !h.syncTokenAnswerable(position.anchor, updatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	return answer, nil
}
