package dav

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/http/readdeadline"
	"github.com/jw6ventures/calcard/internal/http/trafficcapture"
	"golang.org/x/sync/semaphore"
)

// Every authenticated DAV request that sends a body -- a read (PROPFIND,
// REPORT) or a write (PUT, PROPPATCH, MKCOL, MKCALENDAR, LOCK, ACL), and any
// extension route -- has it read into memory under one process-wide
// admission:
//
//   - a request reserves the bytes of the buffer its body is read into from
//     one budget, APP_DAV_MAX_BUFFERED_BODY_BYTES, before it allocates it:
//     a declared Content-Length exactly; a body of unknown length
//     undeclaredBodyStep first and, only once it outgrows that, the rest of
//     the 10 MiB it may reach. However many requests arrive, the buffers
//     being read or held at once total at most the budget;
//   - a read, and a request to an extension route, is admitted before its
//     handler runs, so a read's body is in memory before it waits for a
//     snapshot connection. A built-in write is admitted when its handler
//     first reads its body (admittingBody), after the privilege, lock and
//     precondition checks before that read: a client that may not write is
//     refused before it is invited (100 Continue) to send its body, and
//     holds none of the budget;
//   - the wait for budget and the read itself both end at the request's
//     admission deadline (admissionContext): a request still waiting is
//     answered 503 with Retry-After (RFC 9110 §15.6.4), and one whose body
//     has not arrived by then 408 (RFC 9110 §15.5.9), which is the status for
//     a request message the server stopped waiting for -- the capacity it
//     needed was granted, so 503 would misdescribe it;
//   - the reservation is held until the handler returns, so the body
//     outlives the read snapshot and a handler may read it after its headers
//     are written.
//
// A refusal that leaves the body unread carries Connection: close on
// HTTP/1.x. Without it net/http would read the rest of the body, up to
// 256 KiB, before sending the response, so a client withholding its body
// would not see the refusal until its read deadline.

// errBodyBudgetExhausted reports that a request's body could not be reserved
// from the buffered-body budget before its admission deadline.
var errBodyBudgetExhausted = errors.New("no room to buffer the request body before the admission deadline")

// errBodyGrowthRefused reports that a body of unknown length could not grow
// past its first buffer at once (bodyReservation.growHolding). It is an
// errBodyBudgetExhausted, answered alike, but refused without waiting.
var errBodyGrowthRefused = fmt.Errorf("%w: no room for the body to grow at once", errBodyBudgetExhausted)

// errBodyPastDeclaredLength reports a body that went on past its declared
// Content-Length.
var errBodyPastDeclaredLength = errors.New("request body longer than its Content-Length")

// errBodyAfterHandler refuses a read of a deferred body once its handler has
// returned.
var errBodyAfterHandler = errors.New("request body read after its handler returned")

// undeclaredBodyStep is the buffer a body of unknown length, as a chunked
// request sends, is first read into and charged. Most such bodies end within
// it; one that does not is charged the whole 10 MiB limit, its final size
// being unknown, rather than a series of doubling buffers each copied into
// the next.
const undeclaredBodyStep int64 = 64 << 10

// noRelease is the release of a body that holds nothing.
func noRelease() {}

// requestHasBody reports whether r announces a body: a declared length, or a
// chunked body of unknown length. A server request without one has
// http.NoBody, or, over HTTP/2, a length of zero.
func requestHasBody(r *http.Request) bool {
	return r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0
}

// requestBodyToAdmit reports whether r's body goes through the admission: a
// body r announces (requestHasBody), and also an HTTP/2 stream its headers
// left open with a declared length of zero. RFC 9113 §8.1 ends a request at
// END_STREAM, not at its declared length, so such a stream is read to its
// end, under the admission deadline and without a reservation, before a
// handler that reads its body is served: the handler never waits on the
// stream holding a snapshot connection. A method that defines no body is
// left alone unless an extension route serves it: rejectUnexpectedBody has
// already refused any body it sends, so what is left of one is empty and is
// never read for.
func requestBodyToAdmit(r *http.Request, registered bool) bool {
	if _, bodyless := methodsWithoutBody[r.Method]; bodyless && !registered {
		return false
	}
	return r.Body != nil && r.Body != http.NoBody
}

// bufferedBodyBudget is the weighted semaphore bounding the request-body
// bytes DAV requests hold in memory at once, sized by
// cfg.DAV.MaxBufferedBodyBytes, or config.DefaultDAVMaxBufferedBodyBytes when
// that is unset. It is independent of the snapshot slots: a read holds its
// bytes while it queues for a slot.
func (h *DavServer) bufferedBodyBudget() *semaphore.Weighted {
	h.bodyBudgetOnce.Do(func() {
		limit := config.DefaultDAVMaxBufferedBodyBytes
		if h.cfg != nil && h.cfg.DAV.MaxBufferedBodyBytes > 0 {
			limit = h.cfg.DAV.MaxBufferedBodyBytes
		}
		h.bodyBudget = semaphore.NewWeighted(limit)
	})
	return h.bodyBudget
}

// bodyReservation is what one request's body holds of the buffered-body
// budget.
type bodyReservation struct {
	budget  *semaphore.Weighted
	mu      sync.Mutex
	charged int64
}

// grow reserves n more bytes, waiting under ctx when they are not free. Free
// room is taken even once ctx has ended, as acquireWithin takes a free slot,
// but only when no request is waiting ahead, so a large body queued first is
// not passed over indefinitely.
func (b *bodyReservation) grow(ctx context.Context, n int64) error {
	if !b.budget.TryAcquire(n) {
		if err := b.budget.Acquire(ctx, n); err != nil {
			return errBodyBudgetExhausted
		}
	}
	b.add(n)
	return nil
}

// growHolding reserves n more bytes for a body that already holds part of
// the budget, but only when they are free at once. A body that waited while
// holding could wait on what it holds itself: two bodies each waiting for the
// room the other keeps, or a request queued ahead of it for room this body's
// part keeps from it, which the queue lets nothing pass. So a body that
// cannot grow at once is refused then, and returns what it holds.
func (b *bodyReservation) growHolding(n int64) error {
	if !b.budget.TryAcquire(n) {
		return errBodyGrowthRefused
	}
	b.add(n)
	return nil
}

func (b *bodyReservation) add(n int64) {
	b.mu.Lock()
	b.charged += n
	b.mu.Unlock()
}

// release returns everything reserved to the budget. It is idempotent.
func (b *bodyReservation) release() {
	b.mu.Lock()
	charged := b.charged
	b.charged = 0
	b.mu.Unlock()
	if charged > 0 {
		b.budget.Release(charged)
	}
}

// readRequestBody reserves room for r's body under ctx, the request's
// admission context, and reads it into memory (readBody). It returns the
// body, nil when it is empty, the function that returns its reservation,
// which the caller calls once done with the body, and whether traffic
// capture shares the body's bytes. On an error, or an empty body, nothing
// stays reserved. A body declared past the limit is the caller's to refuse
// before calling this.
//
// When traffic capture installed r's body, the body is read past it and the
// buffer handed to capture, which then returns the reservation once it has
// encoded its record, so the memory capture keeps is counted too; release is
// then noRelease.
func (h *DavServer) readRequestBody(ctx context.Context, w http.ResponseWriter, r *http.Request) (data []byte, release func(), captured bool, err error) {
	reservation := &bodyReservation{budget: h.bufferedBodyBudget()}
	// The reservation is returned however this returns, a panic included,
	// unless it is handed on: to traffic capture, or to the caller with the
	// body.
	owned := true
	defer func() {
		if owned {
			reservation.release()
		}
	}()

	src, record := trafficcapture.AdoptBody(r.Body)
	data, err = h.readBody(ctx, w, r, src, reservation)
	if len(data) == 0 {
		// A body that ended, or failed, with nothing read keeps nothing:
		// its buffer and reservation go now, and capture records it, and
		// the error that ended it, with nothing to hold.
		if record != nil {
			record(nil, err, nil)
		}
		return nil, noRelease, false, err
	}
	if record != nil {
		record(data, err, reservation.release)
		owned = false
	}
	if err != nil {
		return nil, noRelease, false, err
	}
	if !owned {
		return data, noRelease, true, nil
	}
	owned = false
	return data, reservation.release, false, nil
}

// admitRequestBody admits r's body (requestBodyToAdmit) before its handler
// runs, under ctx, the request's admission context, and reads it into
// memory. It returns a copy of r carrying the body from memory and the
// function that drops the body and returns its reservation, which the caller
// defers to handler return. When it refuses the request it has answered it
// and reports false.
//
// A body past the 10 MiB limit is refused 413 (RFC 9110 §15.5.14) -- a
// declared one unread, without a reservation. A request to an extension
// route (registered) is passed on instead with a body whose every read fails
// with *http.MaxBytesError, for the route to answer an oversized body itself.
func (h *DavServer) admitRequestBody(ctx context.Context, w http.ResponseWriter, r *http.Request, registered bool) (*http.Request, func(), bool) {
	if !requestBodyToAdmit(r, registered) {
		return r, noRelease, true
	}
	if r.ContentLength > maxDAVBodyBytes {
		return refuseOversizedBody(w, r, registered)
	}
	data, release, captured, err := h.readRequestBody(ctx, w, r)
	if err != nil {
		if errors.Is(err, errRequestTooLarge) {
			return refuseOversizedBody(w, r, registered)
		}
		h.logBodyRefusal(ctx, r, err)
		closeAfterRefusal(w, r)
		writeBodyReadError(w, err)
		return nil, nil, false
	}
	buffered := r.WithContext(r.Context())
	buffered.ContentLength = int64(len(data))
	if data == nil {
		buffered.Body = http.NoBody
		return buffered, noRelease, true
	}
	body := &bufferedBody{data: data, captured: captured}
	buffered.Body = body
	return buffered, func() {
		body.drop()
		release()
	}, true
}

// deferBodyAdmission gives a built-in write's request a body admitted when
// its handler first reads it (admittingBody), under ctx, the request's
// admission context. It returns that request and the function, deferred to
// handler return, that drops the body and returns its reservation.
func (h *DavServer) deferBodyAdmission(ctx context.Context, w http.ResponseWriter, r *http.Request) (*http.Request, func()) {
	body := &admittingBody{h: h, ctx: ctx, w: w, r: r}
	deferred := r.WithContext(r.Context())
	deferred.Body = body
	return deferred, body.finish
}

// admittingBody is a built-in write's request body, reserved and read into
// memory (readRequestBody) at its handler's first read of it. A body that
// cannot be admitted fails that read with the reason: errRequestTooLarge,
// read as *http.MaxBytesError, errBodyBudgetExhausted, a timeout, or the
// client's read error; the handler answers it (writeBodyReadError), and the
// connection is closed after that answer.
type admittingBody struct {
	h   *DavServer
	ctx context.Context
	w   http.ResponseWriter
	r   *http.Request

	once    sync.Once
	body    *bufferedBody
	release func()
	err     error
	refused bool
}

func (b *admittingBody) admit() error {
	b.once.Do(func() {
		b.release = noRelease
		var data []byte
		var captured bool
		if b.r.ContentLength > maxDAVBodyBytes {
			b.err = errRequestTooLarge
		} else {
			data, b.release, captured, b.err = b.h.readRequestBody(b.ctx, b.w, b.r)
		}
		if b.err != nil {
			b.h.logBodyRefusal(b.ctx, b.r, b.err)
			// The handler answers the refusal after this read, so the
			// connection is marked now; its read is ended only when the
			// handler returns (finish), so the handler's context is not
			// ended under it by the server's background read.
			closeConnection(b.w, b.r)
			b.refused = true
			return
		}
		b.body = &bufferedBody{data: data, captured: captured}
	})
	return b.err
}

func (b *admittingBody) Read(p []byte) (int, error) {
	if err := b.admit(); err != nil {
		if errors.Is(err, errRequestTooLarge) {
			return 0, &http.MaxBytesError{Limit: maxDAVBodyBytes}
		}
		return 0, err
	}
	return b.body.Read(p)
}

func (b *admittingBody) Close() error { return nil }

// take admits the body and returns its bytes without copying them, as
// bufferedBody.take does.
func (b *admittingBody) take() ([]byte, error) {
	if err := b.admit(); err != nil {
		return nil, err
	}
	return b.body.take(), nil
}

// finish drops the body and returns its reservation when the handler
// returns, and ends the connection's read after a refused body. A body not
// read by then is never admitted.
func (b *admittingBody) finish() {
	b.once.Do(func() {
		b.release = noRelease
		b.err = errBodyAfterHandler
	})
	if b.body != nil {
		b.body.drop()
	}
	b.release()
	if b.refused {
		expireRead(b.w, b.r)
	}
}

// logBodyRefusal logs a body refused for want of budget or for not arriving
// before the admission deadline; the other refusals are the client's.
func (h *DavServer) logBodyRefusal(ctx context.Context, r *http.Request, err error) {
	var netErr net.Error
	switch {
	case errors.Is(err, errBodyGrowthRefused):
		h.logger().Warn("BodyAdmission", "%s %s could not grow its chunked body past its first buffer at once: the buffered-body budget is in use", r.Method, r.URL.Path)
	case errors.Is(err, errBodyBudgetExhausted):
		h.logger().Warn("BodyAdmission", "%s %s waited for request body memory until its deadline: %v", r.Method, r.URL.Path, context.Cause(ctx))
	case errors.As(err, &netErr) && netErr.Timeout():
		h.logger().Warn("BodyAdmission", "%s %s did not send its body before its deadline: %v", r.Method, r.URL.Path, err)
	}
}

// writeBodyReadError answers a request whose body could not be read: 413
// past the 10 MiB limit, 503 with Retry-After when no room for it freed before
// its admission deadline, 408 when it did not arrive by then, and 400 for a
// body the client broke off or sent malformed.
func writeBodyReadError(w http.ResponseWriter, err error) {
	var netErr net.Error
	switch {
	case errors.Is(err, errRequestTooLarge):
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
	case errors.Is(err, errBodyBudgetExhausted):
		writeStatusText(w, http.StatusServiceUnavailable)
	case errors.As(err, &netErr) && netErr.Timeout():
		http.Error(w, http.StatusText(http.StatusRequestTimeout), http.StatusRequestTimeout)
	default:
		http.Error(w, "failed to read body", http.StatusBadRequest)
	}
}

// readBody reads r's body from src: one of declared length into one buffer
// of that length, then on to its end, so a body that ends in an error, or,
// over HTTP/2, the trailers that come with its end, are known before it is
// used; one declared empty, as an HTTP/2 stream left open may be, to its end
// without a buffer; one of unknown length as readUndeclaredBody does. Each
// buffer is reserved from reservation before it is allocated; a byte past
// maxDAVBodyBytes, or past a declared length, is an error.
//
// The read ends at ctx's deadline, so a client that withholds its body holds
// its reservation no longer than its admission lasts, and is never given
// longer than the server allows the request. Over HTTP/1.x, where
// readdeadline records the deadline net/http set for the request, counted
// from the start of its headers, the connection's read deadline is set to the
// earlier of the two for the read and cleared after it: net/http sets the
// next request's deadlines itself, and a deadline left to pass while the
// handler runs would end the request's context through the server's
// background read. Elsewhere -- over HTTP/2, whose stream read timer runs
// from the stream's headers and cannot be seen -- the deadline net/http set
// is left in place, and a read still pending when ctx ends is interrupted
// then (interruptReadWhenDone).
func (h *DavServer) readBody(ctx context.Context, w http.ResponseWriter, r *http.Request, src io.Reader, reservation *bodyReservation) ([]byte, error) {
	rc := http.NewResponseController(w)
	if current, recorded := readdeadline.Current(ctx); recorded && r.ProtoMajor == 1 {
		if deadline, ok := ctx.Deadline(); ok {
			if !current.IsZero() && current.Before(deadline) {
				deadline = current
			}
			if rc.SetReadDeadline(deadline) == nil {
				defer func() { _ = rc.SetReadDeadline(time.Time{}) }()
			}
		}
	} else {
		defer interruptReadWhenDone(ctx, rc)()
	}
	switch {
	case r.ContentLength == 0:
		return nil, readToEnd(src)
	case r.ContentLength > 0:
		if err := reservation.grow(ctx, r.ContentLength); err != nil {
			return nil, err
		}
		data := make([]byte, r.ContentLength)
		n, err := io.ReadFull(src, data)
		if err == nil {
			err = readToEnd(src)
		}
		return data[:n], err
	}
	return readUndeclaredBody(ctx, src, reservation)
}

// interruptReadWhenDone ends a body read still pending when ctx ends by
// setting the read deadline to that moment, which only ever brings forward
// the deadline net/http set. It returns the function that stops it once the
// read is over.
func interruptReadWhenDone(ctx context.Context, rc *http.ResponseController) func() {
	var mu sync.Mutex
	reading := true
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		if reading {
			_ = rc.SetReadDeadline(time.Now())
		}
	})
	return func() {
		mu.Lock()
		reading = false
		mu.Unlock()
		stop()
	}
}

// readToEnd reads a body whose declared bytes have all been read on to the
// end it then reports: io.EOF is that end, and any byte past it
// errBodyPastDeclaredLength.
func readToEnd(src io.Reader) error {
	var probe [1]byte
	for {
		n, err := src.Read(probe[:])
		switch {
		case n > 0:
			return errBodyPastDeclaredLength
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return err
		}
	}
}

// readUndeclaredBody reads a body of unknown length into a buffer of
// undeclaredBodyStep, and, once a byte past that arrives, into one of the
// whole maxDAVBodyBytes, each reserved before it is allocated. The reservation
// so always covers the buffer the body is held in, which never exceeds the
// limit; the first buffer, at most undeclaredBodyStep, is copied into the
// second and dropped, the one moment the request holds more than it reserved.
// A full buffer grows only once a byte past it arrives, so a body that ends
// at its end reserves no larger one. The larger buffer is reserved while the
// first is held, so only if it is free at once (bodyReservation.growHolding):
// a body that cannot grow then is refused.
func readUndeclaredBody(ctx context.Context, src io.Reader, reservation *bodyReservation) ([]byte, error) {
	if err := reservation.grow(ctx, undeclaredBodyStep); err != nil {
		return nil, err
	}
	buf := make([]byte, 0, undeclaredBodyStep)
	for {
		n, err := src.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			return buf, nil
		}
		if err != nil {
			return buf, err
		}
		if len(buf) < cap(buf) {
			continue
		}
		var probe [1]byte
		if _, err := io.ReadFull(src, probe[:]); errors.Is(err, io.EOF) {
			return buf, nil
		} else if err != nil {
			return buf, err
		}
		if int64(cap(buf)) >= maxDAVBodyBytes {
			return buf, errRequestTooLarge
		}
		if err := reservation.growHolding(maxDAVBodyBytes - int64(cap(buf))); err != nil {
			return buf, err
		}
		next := make([]byte, len(buf), maxDAVBodyBytes)
		copy(next, buf)
		buf = append(next, probe[0])
	}
}

// refuseOversizedBody answers a body past the 10 MiB limit 413, or, with
// passTooLarge, passes r on with a body that reports it too large; see
// admitRequestBody. Either way the body is left unread and the connection
// closed after the answer. A request passed on goes to an extension route,
// which keeps its context until it returns and may hijack the connection, so
// the read is ended only then, by the function it returns, and only on a
// connection the server still owns (expireReadAfterExtension).
func refuseOversizedBody(w http.ResponseWriter, r *http.Request, passTooLarge bool) (*http.Request, func(), bool) {
	if passTooLarge {
		closeConnection(w, r)
		tooLarge := r.WithContext(r.Context())
		tooLarge.Body = oversizedBody{}
		return tooLarge, func() { expireReadAfterExtension(w, r) }, true
	}
	closeAfterRefusal(w, r)
	http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
	return nil, nil, false
}

// closeAfterRefusal marks a refusal that leaves the request body unread to
// close the connection after it (closeConnection) and ends the connection's
// read now (expireRead), for a refusal answered at once.
func closeAfterRefusal(w http.ResponseWriter, r *http.Request) {
	closeConnection(w, r)
	expireRead(w, r)
}

// closeConnection marks the response to close the HTTP/1.x connection after
// it, so net/http sends it at once rather than first reading what is left of
// the request body. HTTP/2 forbids the header (RFC 9113 §8.2.2): a stream is
// reset instead.
func closeConnection(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
}

// expireRead ends the HTTP/1.x connection's read deadline now: after the
// handler returns net/http still reads up to 256 KiB of an unread body before
// closing, and a client withholding it would hold the connection open until
// the server's read timeout. It also ends the request's context once the
// server's background read fails, so it is called only when nothing more is
// to be done under that context.
func expireRead(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}
}

// expireReadAfterExtension is expireRead once an extension route that may
// have hijacked the connection has returned: a hijacked connection belongs to
// whoever it was handed to and keeps its deadline. Where readdeadline does
// not record the connection, whether it was hijacked cannot be told, and the
// read is left to the server's own read timeout.
func expireReadAfterExtension(w http.ResponseWriter, r *http.Request) {
	if hijacked, known := readdeadline.Hijacked(r.Context()); known && !hijacked {
		expireRead(w, r)
	}
}

// oversizedBody is the body of a request passed on with a body past the
// limit: every read fails as http.MaxBytesReader's would.
type oversizedBody struct{}

func (oversizedBody) Read([]byte) (int, error) {
	return 0, &http.MaxBytesError{Limit: maxDAVBodyBytes}
}

func (oversizedBody) Close() error { return nil }

// bufferedBody is a request body held in memory. readDAVBody takes its bytes
// without copying them. captured is set when traffic capture records the same
// bytes (bodySharedWithCapture).
type bufferedBody struct {
	mu       sync.Mutex
	data     []byte
	captured bool
}

// bodySharedWithCapture reports whether traffic capture records the very
// bytes of r's admitted body, which it encodes only after the handler
// returns: a caller handing them to code that may change them in place, as
// an extension's callback may, hands it a copy, so the capture keeps the
// bytes the client sent.
func bodySharedWithCapture(r *http.Request) bool {
	switch b := r.Body.(type) {
	case *bufferedBody:
		return b.captured
	case *admittingBody:
		return b.body != nil && b.body.captured
	}
	return false
}

func (b *bufferedBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	return n, nil
}

func (b *bufferedBody) Close() error { return nil }

// take returns the bytes not yet read, without copying them, and leaves the
// body read to its end.
func (b *bufferedBody) take() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	data := b.data
	b.data = nil
	return data
}

// drop releases the body's hold on its bytes when the handler returns,
// leaving them to the garbage collector once nothing else holds them.
func (b *bufferedBody) drop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data = nil
}

// maxDAVBodyBytes is the largest request body a DAV request may send; see
// config.MaxDAVRequestBodyBytes, which the buffered-body budget is checked
// against.
const maxDAVBodyBytes = config.MaxDAVRequestBodyBytes

var errRequestTooLarge = errors.New("request too large")

func readDAVBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if r.ContentLength > maxBytes {
		return nil, errRequestTooLarge
	}
	// An authenticated request's body is read into memory under the body
	// admission: a read's before its handler runs (admitRequestBody), a
	// built-in write's here, at its first read (admittingBody). It is handed
	// over as it is rather than copied, so the request holds it once. Only a
	// request the server did not admit -- one without a user, or a handler
	// called directly -- reads its body through the limit below.
	var body []byte
	switch b := r.Body.(type) {
	case *bufferedBody:
		body = b.take()
	case *admittingBody:
		var err error
		if body, err = b.take(); err != nil {
			return nil, err
		}
	default:
		return readLimitedBody(w, r, maxBytes)
	}
	if int64(len(body)) > maxBytes {
		return nil, errRequestTooLarge
	}
	return body, nil
}

// readLimitedBody reads a body the admission did not, up to maxBytes.
func readLimitedBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	limitedBody := http.MaxBytesReader(w, r.Body, maxBytes)
	body, err := io.ReadAll(limitedBody)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, errRequestTooLarge
		}
		return nil, err
	}
	return body, nil
}

// methodsWithoutBody are the methods whose definition carries no request body.
var methodsWithoutBody = map[string]struct{}{
	http.MethodGet:     {},
	http.MethodHead:    {},
	http.MethodDelete:  {},
	http.MethodOptions: {},
	methodCopy:         {},
	methodMove:         {},
	methodUnlock:       {},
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

// admitRequest makes the admission checks for an authenticated request and
// returns the writer and request its handler runs with, plus the cleanup to run
// once it returns. A request without a user is passed through untouched.
//
// The checks a path alone decides run before the member is resolved: a
// method the target does not serve is answered 405 with its Allow
// (RFC 9110 §15.5.6) whatever a collection lookup would have done.
//
// A built-in method that defines no body (GET, HEAD, OPTIONS, DELETE,
// COPY, MOVE, UNLOCK) is refused 415 before its body is read or
// admitted (rejectUnexpectedBody). An extension route for the method
// decides for itself.
//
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
func (h *DavServer) admitRequest(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, func(), bool) {
	if _, authenticated := auth.UserFromContext(r.Context()); !authenticated {
		return w, r, noRelease, true
	}
	if rejectBirthdayCalendarMutation(w, r) || h.refuseUnsupportedMethod(w, r) {
		return w, r, nil, false
	}
	_, registered := h.registeredRoute(r)
	if !registered && rejectUnexpectedBody(w, r) {
		return w, r, nil, false
	}
	readOnly := readSnapshotMethod(r.Method)
	switch {
	case readOnly || (registered && requestBodyToAdmit(r, true)):
		ctx, cancel := h.admissionContext(r)
		admitted, releaseBody, ok := h.admitRequestBody(ctx, w, r, registered)
		if !ok {
			cancel()
			return w, admitted, nil, false
		}
		if !readOnly {
			cancel()
			return w, admitted, releaseBody, true
		}
		var done func()
		if w, admitted, done, ok = h.beginReadSnapshot(ctx, cancel, w, admitted); !ok {
			releaseBody()
			cancel()
			return w, admitted, nil, false
		}
		return w, admitted, func() { done(); releaseBody(); cancel() }, true
	case requestBodyToAdmit(r, false):
		ctx, cancel := h.admissionContext(r)
		deferred, finishBody := h.deferBodyAdmission(ctx, w, r)
		return w, deferred, func() { finishBody(); cancel() }, true
	}
	return w, r, noRelease, true
}
