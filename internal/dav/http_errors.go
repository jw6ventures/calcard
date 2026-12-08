package dav

import (
	"errors"
	"io"
	"net/http"

	"github.com/jw6ventures/calcard/internal/store"
)

// writeInsufficientStorage answers a request the server will not complete
// because it exceeds a configured bound. RFC 4918 names no condition for the
// status, so the body is the status text: the sentinels that reach here carry
// storage and query detail a client has no business reading.
func writeInsufficientStorage(w http.ResponseWriter) {
	http.Error(w, http.StatusText(http.StatusInsufficientStorage), http.StatusInsufficientStorage)
}

// davRetryAfterSeconds is the Retry-After sent with a 503 while the store is
// unavailable.
const davRetryAfterSeconds = "5"

// serverFailureStatus is the status for a request that failed for a reason of
// the server's own: 503 while the database cannot be reached, which clients
// retry later, and 500 otherwise.
func serverFailureStatus(err error) int {
	if store.IsUnavailable(err) {
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

// writeStatusText answers with status and its text alone, adding Retry-After
// to a 503. Callers whose error carries storage or connection detail log it
// rather than send it.
func writeStatusText(w http.ResponseWriter, status int) {
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", davRetryAfterSeconds)
	}
	http.Error(w, http.StatusText(status), status)
}

// writeServerFailure answers a request that failed with err for a reason of
// the server's own. While the store is unavailable it answers 503 with the
// status text alone so a client retries rather than giving up; otherwise it
// answers 500 with message.
func writeServerFailure(w http.ResponseWriter, err error, message string) {
	if store.IsUnavailable(err) {
		writeStatusText(w, http.StatusServiceUnavailable)
		return
	}
	http.Error(w, message, http.StatusInternalServerError)
}

// writeResourceLookupFailure answers a failed lookup of the resource a request
// names: 404 for one that is not there, otherwise a server failure. Ambiguity
// is a server failure here, as these callers have always answered it.
func writeResourceLookupFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeServerFailure(w, err, "failed to resolve resource")
}

// writeStoreUnavailable answers 503 and reports true when err shows the store
// is unavailable. Callers that map a failed lookup to a client status, such as
// 404 or 403, check it first so an outage never reads as a missing resource.
func writeStoreUnavailable(w http.ResponseWriter, err error) bool {
	if !store.IsUnavailable(err) {
		return false
	}
	writeStatusText(w, http.StatusServiceUnavailable)
	return true
}

func (h *DavServer) writeResponseError(w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	var responseErr *ResponseError
	if errors.As(err, &responseErr) {
		status := responseErr.Status
		if status == 0 {
			status = http.StatusBadRequest
		}
		body := responseErr.Body
		if body == "" {
			body = http.StatusText(status)
		}
		http.Error(w, body, status)
		return true
	}
	if writeStoreUnavailable(w, err) {
		return true
	}
	h.logger().Error("Put", "extension put validator refused the request with an unclassified error: %v", err)
	http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
	return true
}

const xmlContentType = "application/xml; charset=utf-8"

// startXML sets the XML content type and status for a body the caller streams.
func startXML(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", xmlContentType)
	w.WriteHeader(status)
}

// writeXML answers status with body, an XML document.
func writeXML(w http.ResponseWriter, status int, body string) {
	startXML(w, status)
	_, _ = io.WriteString(w, body)
}

const resourceLockedMessage = "resource is locked"

// writeLocked answers a write refused by a lock the request does not hold.
func writeLocked(w http.ResponseWriter) {
	http.Error(w, resourceLockedMessage, http.StatusLocked)
}

// writeResolutionError answers a collection or path resolution failure: 404 "not found"
// for store.ErrNotFound, 409 with the ambiguity sentinel's text for several matching
// collections, and otherwise writeServerFailure with failure.
func writeResolutionError(w http.ResponseWriter, err error, failure string) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		http.Error(w, "not found", http.StatusNotFound)
	case isAmbiguousCollection(err):
		http.Error(w, err.Error(), http.StatusConflict)
	default:
		writeServerFailure(w, err, failure)
	}
}
