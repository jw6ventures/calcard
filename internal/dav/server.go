package dav

import (
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"

	"golang.org/x/sync/semaphore"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/logging"
	"github.com/jw6ventures/calcard/internal/store"
)

// logClass is the component tag applied to every DAV log line.
const logClass = "DAV"

// Options configures a DAV server instance.
type Options struct {
	Config     *config.Config
	Store      *store.Store
	Extensions []Extension
	Logger     logging.Sink
}

// DavServer contains the DAV server state shared by default modules and
// registered extensions. It serves HTTP via ServeHTTP and dispatches each
// WebDAV/CalDAV/CardDAV method to the matching handler.
type DavServer struct {
	cfg      *config.Config
	store    *store.Store
	registry *Registry
	log      *logging.Logger

	publishedOnce sync.Once
	published     authority
	publishedOK   bool

	snapshotSlotsOnce sync.Once
	snapshotSlots     chan struct{}

	bodyBudgetOnce sync.Once
	bodyBudget     *semaphore.Weighted
}

// NewDavServer creates a DAV server with the Community DAV modules and any
// caller-provided extensions registered in order.
func NewDavServer(opts Options) *DavServer {
	registry := NewRegistry()
	registerDefaultDAVModules(registry)
	for _, ext := range opts.Extensions {
		if ext != nil {
			ext.RegisterDAV(registry)
		}
	}
	return &DavServer{cfg: opts.Config, store: opts.Store, registry: registry, log: logging.New(opts.Logger, logClass)}
}

// logger returns a usable logger, lazily creating a no-op one so handlers never
// need to nil-check before logging.
func (h *DavServer) logger() *logging.Logger {
	if h.log == nil {
		h.log = logging.New(nil, logClass)
	}
	return h.log
}

func (h *DavServer) davRegistry() *Registry {
	if h.registry == nil {
		h.registry = NewRegistry()
		registerDefaultDAVModules(h.registry)
	}
	return h.registry
}

func (h *DavServer) RegisteredMethods() []string {
	return h.davRegistry().RegisteredMethods()
}

// RouteRequiresAuth reports whether the registered extension route matching the
// given method and path requires authentication. Routes with no match default
// to requiring auth so callers fail closed.
func (h *DavServer) RouteRequiresAuth(method, requestPath string) bool {
	route, ok := h.davRegistry().methodRoute(method, path.Clean(requestPath))
	if !ok {
		return true
	}
	return route.options.Auth != MethodAuthNone
}

// registeredRoute is the extension route that serves r, if one does: the one
// registered for its method and path, or for a HEAD the GET route.
func (h *DavServer) registeredRoute(r *http.Request) (routeRegistration, bool) {
	route, ok := h.davRegistry().methodRoute(r.Method, path.Clean(r.URL.Path))
	if !ok && r.Method == http.MethodHead {
		route, ok = h.davRegistry().methodRoute(http.MethodGet, path.Clean(r.URL.Path))
	}
	return route, ok
}

func (h *DavServer) handleRegisteredMethod(w http.ResponseWriter, r *http.Request) bool {
	if r == nil {
		return false
	}
	route, ok := h.registeredRoute(r)
	if !ok {
		return false
	}
	if route.options.Auth != MethodAuthNone {
		if _, ok := auth.UserFromContext(r.Context()); !ok {
			h.logger().Error("handleRegisteredMethod", "unauthenticated request for %s %s", r.Method, r.URL.Path)
			http.Error(w, "missing user", http.StatusUnauthorized)
			return true
		}
	}
	h.logger().Trace("handleRegisteredMethod", "dispatching %s %s to registered handler", r.Method, r.URL.Path)
	route.handler(w, r)
	return true
}

// ensureRequestCaches installs the shared request state used by ACL, lock and
// collection-resolution lookups unless the request already carries it.
func ensureRequestCaches(r *http.Request) *http.Request {
	if davRequestStateFromContext(r.Context()) != nil {
		return r
	}
	ctx := withMemberNameCache(withDAVRequestState(r.Context()))
	davRequestStateFromContext(ctx).setPrimaryDAVTarget(parseRequestDAVTarget(r))
	return r.WithContext(ctx)
}

func (h *DavServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.logger().Debug("ServeHTTP", "%s %s", r.Method, r.URL.Path)
	h.serveRequest(w, r)
}

func (h *DavServer) serveRequest(w http.ResponseWriter, r *http.Request) {
	r = ensureRequestCaches(r)
	if status := unservableTargetStatus(r); status != 0 {
		writeStatusText(w, status)
		return
	}
	// The checks a path alone decides run before the member is resolved: a
	// method the target does not serve is answered 405 with its Allow
	// (RFC 9110 §15.5.6) whatever a collection lookup would have done.
	_, authenticated := auth.UserFromContext(r.Context())
	if authenticated {
		if rejectBirthdayCalendarMutation(w, r) || h.refuseUnsupportedMethod(w, r) {
			return
		}
		// A built-in method that defines no body (GET, HEAD, OPTIONS, DELETE,
		// COPY, MOVE, UNLOCK) is refused 415 before its body is read or
		// admitted (rejectUnexpectedBody). An extension route for the method
		// decides for itself.
		_, registered := h.registeredRoute(r)
		if !registered && rejectUnexpectedBody(w, r) {
			return
		}
		// Every read an authenticated read request makes runs in one
		// read-only snapshot, so its access decisions and the data it
		// returns under them come from one database state: a concurrent MOVE
		// or ACL change is seen by the whole request or by none of it. Writes
		// are never wrapped. A read's body, and an extension route's, is
		// admitted and read into memory before its handler runs
		// (admitRequestBody), and the snapshot's connection is held only
		// while the request reads the database (beginReadSnapshot). A
		// built-in write's body is admitted when its handler first reads it,
		// after the checks that may refuse it (deferBodyAdmission).
		readOnly := readSnapshotMethod(r.Method)
		switch {
		case readOnly || registered && requestBodyToAdmit(r, true):
			ctx, cancel := h.admissionContext(r)
			defer cancel()
			var releaseBody func()
			var ok bool
			if r, releaseBody, ok = h.admitRequestBody(ctx, w, r, registered); !ok {
				return
			}
			defer releaseBody()
			if !readOnly {
				cancel()
			} else {
				var done func()
				if w, r, done, ok = h.beginReadSnapshot(ctx, cancel, w, r); !ok {
					return
				}
				defer done()
			}
		case requestBodyToAdmit(r, false):
			ctx, cancel := h.admissionContext(r)
			defer cancel()
			var finishBody func()
			r, finishBody = h.deferBodyAdmission(ctx, w, r)
			defer finishBody()
		}
	}
	if err := h.resolvePrimaryMemberName(r); err != nil {
		writeServerFailure(w, err, "failed to resolve resource")
		return
	}
	if h.handleRegisteredMethod(w, r) {
		return
	}
	if rejectUnexpectedBody(w, r) {
		return
	}
	switch r.Method {
	case http.MethodOptions:
		h.options(w, r)
	case http.MethodHead:
		h.head(w, r)
	case http.MethodGet:
		h.get(w, r)
	case "PROPFIND":
		h.propfind(w, r)
	case "PROPPATCH":
		h.proppatch(w, r)
	case "MKCOL":
		h.mkcol(w, r)
	case "MKCALENDAR":
		h.mkcalendar(w, r)
	case http.MethodPut:
		h.put(w, r)
	case http.MethodDelete:
		h.delete(w, r)
	case "REPORT":
		h.report(w, r)
	case "COPY":
		h.copy(w, r)
	case "MOVE":
		h.move(w, r)
	case "LOCK":
		h.lock(w, r)
	case "UNLOCK":
		h.unlock(w, r)
	case "ACL":
		h.acl(w, r)
	default:
		h.refuseUnservedMethod(w, r, h.allowedMethods(path.Clean(r.URL.Path)))
	}
}

// readSnapshotMethod reports whether method only reads, and so runs in a read
// snapshot (store.Store.ReadSnapshot): GET, HEAD, PROPFIND, REPORT and
// OPTIONS. RFC 9110 §9.2.1 makes the first three and OPTIONS safe; REPORT is
// safe by RFC 3253 §3.6.
func readSnapshotMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, "PROPFIND", "REPORT":
		return true
	}
	return false
}

// refuseUnsupportedMethod answers a method the target resource does not serve
// with the 405 and Allow RFC 9110 §15.5.6 requires, or 501 for a method no
// resource serves (§9.1). The methods a path serves are the ones OPTIONS
// advertises for it, so the two cannot disagree. A path outside the default
// modules is left to its handler, and so is a request without a user, which
// the handlers answer 401.
func (h *DavServer) refuseUnsupportedMethod(w http.ResponseWriter, r *http.Request) bool {
	cleanPath := path.Clean(r.URL.Path)
	kind := classifyAllowResource(cleanPath)
	if kind == allowKindOther {
		return false
	}
	// GET and HEAD on a collection path are left to the handler, which answers
	// 405 for a collection that exists and 404 for one that does not; the path
	// alone cannot tell the two apart.
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) && (kind == allowKindCalendar || kind == allowKindAddressBook) {
		return false
	}
	allowed := h.allowedMethods(cleanPath)
	for _, method := range allowed {
		if method == r.Method {
			return false
		}
	}
	h.refuseUnservedMethod(w, r, allowed)
	return true
}

// refuseUnservedMethod answers a method that is not served at the target. A
// method HTTP or DAV defines is a 405 whose Allow lists what the target
// supports (RFC 9110 §15.5.6); one the server does not recognise is a 501
// (RFC 9110 §9.1).
func (h *DavServer) refuseUnservedMethod(w http.ResponseWriter, r *http.Request, allowed []string) {
	if !h.isRecognisedMethod(r.Method) {
		http.Error(w, "method not implemented", http.StatusNotImplemented)
		return
	}
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
}

func (h *DavServer) isRecognisedMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPatch, http.MethodTrace, http.MethodConnect:
		return true
	}
	for _, known := range davAllowMethods {
		if known == method {
			return true
		}
	}
	for _, known := range h.RegisteredMethods() {
		if known == method {
			return true
		}
	}
	return false
}

// methodsWithoutBody are the methods whose definition carries no request body.
var methodsWithoutBody = map[string]struct{}{
	http.MethodGet:     {},
	http.MethodHead:    {},
	http.MethodDelete:  {},
	http.MethodOptions: {},
	"COPY":             {},
	"MOVE":             {},
	"UNLOCK":           {},
}

// rejectUnexpectedBody answers 415 to a request that sends a body with a method
// that defines none, which RFC 4918 §8.4 requires of a server that would
// otherwise ignore it. A client that meant the body to change the request's
// meaning must not have it dropped silently. The body is left unread, so the
// refusal closes the connection (closeAfterRefusal). A body whose first read
// fails is answered as the read of any other body that fails is
// (writeBodyReadError): 408 when it did not arrive in time, 400 when its
// chunked framing was broken off or malformed. It is neither a body nor none,
// and such a request is not served as if it carried none.
func rejectUnexpectedBody(w http.ResponseWriter, r *http.Request) bool {
	if _, ok := methodsWithoutBody[r.Method]; !ok {
		return false
	}
	carries, err := requestCarriesBody(r)
	switch {
	case err != nil:
		closeAfterRefusal(w, r)
		writeBodyReadError(w, err)
		return true
	case carries:
		closeAfterRefusal(w, r)
		http.Error(w, "request body not supported for "+r.Method, http.StatusUnsupportedMediaType)
		return true
	}
	return false
}

// requestCarriesBody reports whether the request has a non-empty body. A
// declared length counts unread, and a declared length of zero, as an HTTP/2
// request without a body has, does not count. A body of unknown length, as a
// chunked request has, counts once a byte of it arrives -- unless reading
// that byte could make net/http invite the client to send it with a 100
// Continue (RFC 9110 §10.1.1): over HTTP/1.x when the client sent
// Expect: 100-continue, which announces a body and waits for the
// invitation; and over HTTP/2 always, since net/http drops the Expect field
// from the request yet sends 100 Continue at the first read. Such a body
// counts unread: over HTTP/2 a stream that announced data frames carries a
// body. A read that fails before a byte arrives, other than at the body's
// clean end, is returned.
func requestCarriesBody(r *http.Request) (bool, error) {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
		return false, nil
	}
	if r.ContentLength > 0 || r.ProtoMajor >= 2 || headerHasToken(r.Header.Get("Expect"), "100-continue") {
		return true, nil
	}
	var first [1]byte
	n, err := io.ReadFull(r.Body, first[:])
	switch {
	case n > 0:
		return true, nil
	case errors.Is(err, io.EOF):
		return false, nil
	}
	return false, err
}

// headerHasToken reports whether the comma-separated header value carries
// token, compared case-insensitively (RFC 9110 §5.6.1).
func headerHasToken(value, token string) bool {
	for field := range strings.SplitSeq(value, ",") {
		if strings.EqualFold(strings.TrimSpace(field), token) {
			return true
		}
	}
	return false
}

// The named method entry points are retained for callers that mount or test a
// single DAV method. All of them use the same dispatcher as ServeHTTP.
func (h *DavServer) Options(w http.ResponseWriter, r *http.Request)    { h.serveRequest(w, r) }
func (h *DavServer) Head(w http.ResponseWriter, r *http.Request)       { h.serveRequest(w, r) }
func (h *DavServer) Get(w http.ResponseWriter, r *http.Request)        { h.serveRequest(w, r) }
func (h *DavServer) Propfind(w http.ResponseWriter, r *http.Request)   { h.serveRequest(w, r) }
func (h *DavServer) Proppatch(w http.ResponseWriter, r *http.Request)  { h.serveRequest(w, r) }
func (h *DavServer) Mkcol(w http.ResponseWriter, r *http.Request)      { h.serveRequest(w, r) }
func (h *DavServer) Mkcalendar(w http.ResponseWriter, r *http.Request) { h.serveRequest(w, r) }
func (h *DavServer) Put(w http.ResponseWriter, r *http.Request)        { h.serveRequest(w, r) }
func (h *DavServer) Delete(w http.ResponseWriter, r *http.Request)     { h.serveRequest(w, r) }
func (h *DavServer) Report(w http.ResponseWriter, r *http.Request)     { h.serveRequest(w, r) }
func (h *DavServer) Copy(w http.ResponseWriter, r *http.Request)       { h.serveRequest(w, r) }
func (h *DavServer) Move(w http.ResponseWriter, r *http.Request)       { h.serveRequest(w, r) }
func (h *DavServer) Lock(w http.ResponseWriter, r *http.Request)       { h.serveRequest(w, r) }
func (h *DavServer) Unlock(w http.ResponseWriter, r *http.Request)     { h.serveRequest(w, r) }
func (h *DavServer) Acl(w http.ResponseWriter, r *http.Request)        { h.serveRequest(w, r) }

func registerDefaultDAVModules(r *Registry) {
	for _, prefix := range []string{
		"/dav",
		"/dav/principals",
		"/dav/calendars",
		"/dav/addressbooks",
	} {
		r.RegisterCollection(prefix)
	}
}
