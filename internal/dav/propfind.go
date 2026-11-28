package dav

import (
	"bytes"
	"errors"
	"net/http"
	"strings"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// propfindInfinityEnabled reports whether Depth: infinity PROPFIND is served.
// Enabled by default (including when no config is wired, as in tests); the
// APP_DAV_PROPFIND_INFINITY_ENABLED env var can turn it off.
func (h *DavServer) propfindInfinityEnabled() bool {
	return h == nil || h.cfg == nil || h.cfg.DAV.PropfindInfinityEnabled
}

func (h *DavServer) propfind(w http.ResponseWriter, r *http.Request) {
	depth := strings.ToLower(strings.TrimSpace(r.Header.Get("Depth")))
	if depth == "" {
		// RFC 4918 §9.1: a missing Depth header means Depth: infinity.
		depth = "infinity"
	}
	h.logger().Trace("Propfind", "PROPFIND %s depth=%s", r.URL.Path, depth)

	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	switch depth {
	case "0", "1":
	case "infinity":
		// RFC 4918 §9.1.1: servers may refuse infinite-depth PROPFIND, but
		// must say so instead of silently degrading the depth.
		if !h.propfindInfinityEnabled() {
			writeDAVError(w, http.StatusForbidden, "propfind-finite-depth")
			return
		}
	default:
		http.Error(w, "invalid Depth header", http.StatusBadRequest)
		return
	}

	var body []byte
	if r.Body != nil && r.Body != http.NoBody {
		var err error
		body, err = readDAVBody(w, r, maxDAVBodyBytes)
		if err != nil {
			if errors.Is(err, errRequestTooLarge) {
				http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "failed to read body", http.StatusBadRequest)
			}
			return
		}
	}
	var propfindReq propfindRequest
	// RFC 4918 §9.1: an empty body is an allprop request. A chunked request
	// carries no length to announce that, so emptiness is judged by what was
	// read, and XML whitespace alone is no document either.
	if len(bytes.Trim(body, xmlWhitespace)) != 0 {
		if h.propfindBodyExceedsPropertyLimit(body) {
			h.logger().Trace("Propfind", "rejected %s: requests more than %d distinct properties", r.URL.Path, h.requestedPropertyLimit())
			http.Error(w, "PROPFIND requests too many properties", http.StatusRequestEntityTooLarge)
			return
		}
		if err := safeUnmarshalXML(body, &propfindReq); err != nil {
			// RFC 4918 §9.1: a request body that is not valid XML is a 400,
			// not an implicit allprop.
			http.Error(w, "invalid PROPFIND body", http.StatusBadRequest)
			return
		}
	} else {
		propfindReq.AllProp = &struct{}{}
	}
	// calendar-data and address-data are REPORT selectors, not WebDAV
	// properties, so PROPFIND must never return their values.
	propfindReq.suppressData = true

	responses, err := h.buildPropfindResponses(r.Context(), r, r.URL.Path, depth, user, &propfindReq)
	if err != nil {
		if errors.Is(err, errForbidden) {
			writeNeedPrivileges(w, r.URL.Path, "read")
			return
		}
		// The generated birthday collection is read under the report row
		// budget, and a PROPFIND deep enough to reach it inherits that refusal.
		if errors.Is(err, errTooManyCandidateRows) {
			writeInsufficientStorage(w)
			return
		}
		// An answer past the multistatus ceiling is refused as the encoder
		// would refuse it, before it is built whole, and after the request's
		// preconditions, as a fully built one is.
		if errors.Is(err, errMultistatusTooLarge) {
			if h.requireReadPreconditions(w, r) {
				writeInsufficientStorage(w)
			}
			return
		}
		// The request was validated before the build began, so a failure the
		// build does not name is the server's own.
		status := serverFailureStatus(err)
		if errors.Is(err, errAmbiguousCalendar) || errors.Is(err, errAmbiguousAddressBook) {
			status = http.StatusConflict
		}
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, http.ErrNotSupported) {
			status = http.StatusNotFound
		}
		h.logger().Error("Propfind", "failed to build responses for %s (status %d): %v", r.URL.Path, status, err)
		writeStatusText(w, status)
		return
	}
	if !h.requireReadPreconditions(w, r) {
		return
	}
	h.logger().Debug("Propfind", "%s returned %d responses", r.URL.Path, len(responses))
	responses, limitExceeded := h.capMultistatusResponses(responses)
	if limitExceeded {
		setCollectionContentLocation(w, r)
		h.writeBoundedMultiStatus(w, newMultistatus(responses, ""))
		return
	}

	setCollectionContentLocation(w, r)
	h.writeBoundedMultiStatus(w, newMultistatus(responses, ""))
}
