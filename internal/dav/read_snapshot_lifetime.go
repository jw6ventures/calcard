package dav

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/jw6ventures/calcard/internal/config"
)

// A read snapshot (store.Store.ReadSnapshot) holds one pool connection, so
// how long it lives decides how many DAV reads the pool can carry. It is held
// only while the request reads the database:
//
//   - the request body is read into memory before the snapshot opens, so a
//     client that sends its body slowly holds no connection while it does;
//   - the snapshot ends at the first byte of the final response --
//     WriteHeader with a non-1xx status, Write or Flush -- so a client that
//     reads its answer slowly, or stops reading and fills the TCP window,
//     holds none while it is written;
//   - at most cfg.DB.MaxReadSnapshotConns snapshots are open at once, below
//     the pool size, so a burst of DAV reads leaves connections to sign-in,
//     writes, the UI and API, and the readiness check.
//
// The bodies those reads hold in memory are bounded the same way: every read
// reserves its body's bytes from one budget, cfg.DAV.MaxBufferedBodyBytes,
// before it reads them, and keeps them until its response starts. A burst of
// reads queued for slots therefore holds at most that much, however many
// clients send it.
//
// Every read handler parses its body and builds its whole answer before
// writing any of it -- multistatus bodies are encoded into a buffer, and
// precondition reads come before the status they decide -- so ending the
// snapshot and returning the body's bytes at the first write cuts off no
// read. A read made after it fails with sql.ErrTxDone.

// errBodyBudgetExhausted reports that a read's body could not be reserved
// from the buffered-body budget before its admission deadline.
var errBodyBudgetExhausted = errors.New("no room to buffer the request body before the admission deadline")

// beginReadSnapshot reserves room for r's body and reads it into memory,
// waits for a snapshot slot and opens the request's read snapshot. It returns
// the writer and request the handler is to use and the function that ends the
// snapshot, which the caller defers. When it cannot open the snapshot it has
// answered the request and reports false.
//
// Each wait -- for body memory, a slot, a connection -- ends at the read's
// admission deadline (admissionContext), and so does the snapshot itself. A
// read that has not been admitted by then is answered 503 with Retry-After
// (RFC 9110 §15.6.4), which the deadline leaves time to write.
func (h *DavServer) beginReadSnapshot(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, func(), bool) {
	ctx, cancel := h.admissionContext(r)
	r, body, err := h.bufferRequestBody(ctx, w, r)
	if err != nil {
		switch {
		case errors.Is(err, errBodyBudgetExhausted):
			h.logger().Warn("ReadSnapshot", "%s %s waited for request body memory until its deadline: %v", r.Method, r.URL.Path, context.Cause(ctx))
			writeStatusText(w, http.StatusServiceUnavailable)
		case errors.Is(err, errRequestTooLarge):
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		default:
			http.Error(w, "failed to read body", http.StatusBadRequest)
		}
		cancel()
		return nil, nil, nil, false
	}

	slots := h.readSnapshotSlots()
	if slots != nil && !acquireWithin(ctx, slots) {
		h.logger().Warn("ReadSnapshot", "%s %s waited for a read snapshot slot until its deadline: %v", r.Method, r.URL.Path, context.Cause(ctx))
		body.release()
		cancel()
		writeStatusText(w, http.StatusServiceUnavailable)
		return nil, nil, nil, false
	}
	snapCtx, release, err := h.store.ReadSnapshot(ctx)
	if err != nil {
		// Whether the deadline ended the wait is read before cancel, which
		// ends ctx whatever made BeginTx fail.
		expired := ctx.Err() != nil
		if slots != nil {
			<-slots
		}
		body.release()
		cancel()
		if expired {
			h.logger().Warn("ReadSnapshot", "%s %s got no database connection before its deadline: %v", r.Method, r.URL.Path, err)
			writeStatusText(w, http.StatusServiceUnavailable)
		} else {
			writeServerFailure(w, err, "failed to open read snapshot")
		}
		return nil, nil, nil, false
	}
	var once sync.Once
	end := func() {
		once.Do(func() {
			release()
			if slots != nil {
				<-slots
			}
			body.release()
		})
	}
	done := func() {
		end()
		cancel()
	}
	return &snapshotReleasingWriter{ResponseWriter: w, release: end}, r.WithContext(snapCtx), done, true
}

// admissionContext is the context a read waits for admission under, and then
// reads the database under: r's own, ended refusalMargin before the HTTP write
// timeout, and for a REPORT also at APP_DAV_REPORT_TIMEOUT, which so counts
// the time the REPORT queues.
//
// net/http sets a connection's write deadline to the write timeout once it has
// read the request, before the handler runs, and the router ends the request's
// context at the same timeout, so a refusal written when either has passed
// never reaches the client. The margin is kept instead of extending the write
// deadline (http.ResponseController.SetWriteDeadline) because it needs no
// cooperation from the writers wrapping the response, keeps every response
// within the write timeout the operator set, and ends the read's own database
// work early enough that a failure there can be answered too.
func (h *DavServer) admissionContext(r *http.Request) (context.Context, context.CancelFunc) {
	ctx, cancel := r.Context(), context.CancelFunc(func() {})
	if writeTimeout := h.writeTimeout(); writeTimeout > 0 {
		deadline := time.Now().Add(writeTimeout)
		if requestDeadline, ok := ctx.Deadline(); ok && requestDeadline.Before(deadline) {
			deadline = requestDeadline
		}
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-refusalMargin(writeTimeout)))
	}
	if r.Method == "REPORT" {
		if timeout := h.reportTimeout(); timeout > 0 {
			var cancelReport context.CancelFunc
			ctx, cancelReport = context.WithTimeout(ctx, timeout)
			cancelAdmission := cancel
			cancel = func() {
				cancelReport()
				cancelAdmission()
			}
		}
	}
	return ctx, cancel
}

// refusalMargin is how long before the write timeout a read stops waiting to
// be admitted: a tenth of the timeout and at least a second, which a 503 of a
// few hundred bytes, taken by the socket's send buffer at once, needs far less
// than, but never more than half the timeout, so a short timeout still leaves
// the read time to be admitted.
func refusalMargin(writeTimeout time.Duration) time.Duration {
	return min(max(time.Second, writeTimeout/10), writeTimeout/2)
}

// writeTimeout is APP_HTTP_WRITE_TIMEOUT, or 0 when the server has no
// configuration.
func (h *DavServer) writeTimeout() time.Duration {
	if h == nil || h.cfg == nil {
		return 0
	}
	return h.cfg.HTTP.WriteTimeout
}

// readSnapshotSlots is the semaphore bounding open read snapshots, sized by
// cfg.DB.MaxReadSnapshotConns; nil, for no bound, when that is unset.
func (h *DavServer) readSnapshotSlots() chan struct{} {
	h.snapshotSlotsOnce.Do(func() {
		if h.cfg != nil && h.cfg.DB.MaxReadSnapshotConns > 0 {
			h.snapshotSlots = make(chan struct{}, h.cfg.DB.MaxReadSnapshotConns)
		}
	})
	return h.snapshotSlots
}

// bufferedBodyBudget is the weighted semaphore bounding the request-body bytes
// reads hold in memory at once, sized by cfg.DAV.MaxBufferedBodyBytes, or
// config.DefaultDAVMaxBufferedBodyBytes when that is unset. It is independent
// of the snapshot slots: a read holds its bytes while it queues for a slot.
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

// acquireWithin takes a snapshot slot, waiting under ctx when none is free. A
// free slot is taken even once ctx has ended: the deadline bounds a wait, and
// a read that needs none is not refused for capacity it has.
func acquireWithin(ctx context.Context, slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
	}
	select {
	case slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// reserveWithin reserves n bytes of the buffered-body budget, waiting under
// ctx when they are not free, and so, like acquireWithin, takes free room even
// once ctx has ended. Free room is taken only when no read is waiting ahead,
// so a large body queued first is not passed over indefinitely.
func reserveWithin(ctx context.Context, budget *semaphore.Weighted, n int64) error {
	if budget.TryAcquire(n) {
		return nil
	}
	if err := budget.Acquire(ctx, n); err != nil {
		return errBodyBudgetExhausted
	}
	return nil
}

// bufferRequestBody reads r's body, within the maxDAVBodyBytes every DAV body
// is held to, and returns a copy of r carrying it from memory, so nothing the
// handler reads from the body afterwards waits on the client, with the
// bufferedBody that returns its bytes to the budget. An empty body becomes
// http.NoBody, as a request without one has, and the length becomes the one
// read, which a chunked request did not announce.
//
// The bytes are reserved before they are read, waiting under ctx for room: a
// declared Content-Length whole, and a body of unknown length one buffer at a
// time as it grows. A body declared past maxDAVBodyBytes is refused unread.
func (h *DavServer) bufferRequestBody(ctx context.Context, w http.ResponseWriter, r *http.Request) (*http.Request, *bufferedBody, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return r, nil, nil
	}
	if r.ContentLength > maxDAVBodyBytes {
		return r, nil, errRequestTooLarge
	}
	budget := h.bufferedBodyBudget()
	var data []byte
	var charged int64
	var err error
	if r.ContentLength > 0 {
		data, charged, err = readDeclaredBody(ctx, budget, r)
	} else {
		data, charged, err = readUndeclaredBody(ctx, budget, w, r)
	}
	if err != nil {
		return r, nil, err
	}
	buffered := r.WithContext(r.Context())
	buffered.ContentLength = int64(len(data))
	if len(data) == 0 {
		budget.Release(charged)
		buffered.Body = http.NoBody
		return buffered, nil, nil
	}
	body := &bufferedBody{data: data, budget: budget, charged: charged}
	buffered.Body = body
	return buffered, body, nil
}

// readDeclaredBody reserves r's declared Content-Length, then reads exactly
// that many bytes into one buffer of that size.
func readDeclaredBody(ctx context.Context, budget *semaphore.Weighted, r *http.Request) ([]byte, int64, error) {
	size := r.ContentLength
	if err := reserveWithin(ctx, budget, size); err != nil {
		return nil, 0, err
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r.Body, data); err != nil {
		budget.Release(size)
		return nil, 0, err
	}
	return data, size, nil
}

// undeclaredBodyStep is the first buffer a body of unknown length is read
// into; each next one is twice the last, up to maxDAVBodyBytes.
const undeclaredBodyStep int64 = 64 << 10

// readUndeclaredBody reads a body of unknown length, as a chunked request
// sends, into a buffer that doubles as it fills. A full buffer grows only once
// a byte past it arrives, so an empty body keeps no buffer and one that ends
// at a buffer's end reserves no larger one. Each larger buffer is reserved
// before it is allocated and the smaller one returned once copied, so the
// reservation covers both while both are live. A read that already holds part
// of the budget waits for more under the same deadline as every other wait,
// so reads stalled on one another end at their deadlines.
func readUndeclaredBody(ctx context.Context, budget *semaphore.Weighted, w http.ResponseWriter, r *http.Request) ([]byte, int64, error) {
	limited := http.MaxBytesReader(w, r.Body, maxDAVBodyBytes)
	var buf []byte
	var charged int64
	fail := func(err error) ([]byte, int64, error) {
		budget.Release(charged)
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			err = errRequestTooLarge
		}
		return nil, 0, err
	}
	for {
		if len(buf) == cap(buf) {
			// The body is complete if no byte follows; a byte past
			// maxDAVBodyBytes is the MaxBytesError that refuses it. The
			// byte read to tell is reserved like every other.
			if err := reserveWithin(ctx, budget, 1); err != nil {
				return fail(err)
			}
			charged++
			var probe [1]byte
			if _, err := io.ReadFull(limited, probe[:]); err == io.EOF {
				budget.Release(1)
				return buf, charged - 1, nil
			} else if err != nil {
				return fail(err)
			}
			size := min(max(2*int64(cap(buf)), undeclaredBodyStep), maxDAVBodyBytes)
			if err := reserveWithin(ctx, budget, size); err != nil {
				return fail(err)
			}
			next := make([]byte, len(buf), size)
			copy(next, buf)
			budget.Release(charged)
			buf, charged = append(next, probe[0]), size
		}
		n, err := limited.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			return buf, charged, nil
		}
		if err != nil {
			return fail(err)
		}
	}
}

// bufferedBody is a read's request body held in memory, charged to the
// buffered-body budget until release. readDAVBody takes its bytes without
// copying them.
type bufferedBody struct {
	mu      sync.Mutex
	data    []byte
	budget  *semaphore.Weighted
	charged int64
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

// release returns the body's bytes to the budget and drops the body's hold on
// them, leaving them to the garbage collector once the handler holds none.
// The response has started by then, so the handler has parsed its body. It is
// idempotent, and a nil body has nothing to release.
func (b *bufferedBody) release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.budget != nil {
		b.budget.Release(b.charged)
		b.budget = nil
	}
	b.data = nil
}

// snapshotReleasingWriter ends the request's read snapshot, and returns its
// body's bytes to the budget, when the final response starts: at its first
// non-informational WriteHeader, Write or Flush, before any of it reaches the
// network.
type snapshotReleasingWriter struct {
	http.ResponseWriter
	release func()
}

// WriteHeader passes an informational status, such as 103 Early Hints, on
// without ending the snapshot: RFC 9110 §15.2 sends a 1xx ahead of the final
// response, which the handler has still to read for. 101 Switching Protocols
// is final, as net/http treats it.
func (w *snapshotReleasingWriter) WriteHeader(status int) {
	if status < 100 || status > 199 || status == http.StatusSwitchingProtocols {
		w.release()
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *snapshotReleasingWriter) Write(p []byte) (int, error) {
	w.release()
	return w.ResponseWriter.Write(p)
}

// Flush implements http.Flusher; a writer that cannot flush ignores it, as
// http.ResponseController reports.
func (w *snapshotReleasingWriter) Flush() {
	w.release()
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *snapshotReleasingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
