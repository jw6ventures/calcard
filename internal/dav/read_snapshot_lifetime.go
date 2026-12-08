package dav

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// A read snapshot (store.Store.ReadSnapshot) holds one pool connection, so
// how long it lives decides how many DAV reads the pool can carry. It is held
// only while the request reads the database:
//
//   - the request body is read into memory, under the body admission of
//     body_admission.go, before the snapshot opens, so a client that sends
//     its body slowly holds no connection while it does;
//   - the snapshot ends at the first byte of the final response --
//     WriteHeader with a non-1xx status, Write or Flush -- so a client that
//     reads its answer slowly, or stops reading and fills the TCP window,
//     holds none while it is written;
//   - at most cfg.DB.MaxReadSnapshotConns snapshots are open at once, below
//     the pool size, so a burst of DAV reads leaves connections to sign-in,
//     writes, the UI and API, and the readiness check.
//
// Every read handler parses its body and builds its whole answer before
// writing any of it -- multistatus bodies are encoded into a buffer, and
// precondition reads come before the status they decide -- so ending the
// snapshot at the first write cuts off no read. A read made after it fails
// with sql.ErrTxDone. The buffered body outlives the snapshot: it is dropped,
// and its bytes returned to the buffered-body budget, only when the handler
// returns, so a handler that reads its body after writing its headers still
// has it.

// beginReadSnapshot waits for a snapshot slot and opens the request's read
// snapshot under ctx, the request's admission context, which cancel ends. It
// returns the writer and request the handler is to use and the function that
// ends the snapshot and the context, which the caller defers. When it cannot
// open the snapshot it has answered the request, ended ctx and reports false.
//
// Each wait -- for a slot, a connection -- ends at the read's admission
// deadline (admissionContext), and so does the snapshot itself. A read that
// has not been admitted by then is answered 503 with Retry-After
// (RFC 9110 §15.6.4), which the deadline leaves time to write.
func (h *DavServer) beginReadSnapshot(ctx context.Context, cancel context.CancelFunc, w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, func(), bool) {
	slots := h.readSnapshotSlots()
	if slots != nil && !acquireWithin(ctx, slots) {
		h.logger().Warn("ReadSnapshot", "%s %s waited for a read snapshot slot until its deadline: %v", r.Method, r.URL.Path, context.Cause(ctx))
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
		})
	}
	done := func() {
		end()
		cancel()
	}
	return &snapshotReleasingWriter{ResponseWriter: w, release: end}, r.WithContext(snapCtx), done, true
}

// admissionContext is the context a request waits for admission under -- for
// request body memory, and for a read also a snapshot slot and connection --
// reads its body under, and, for a read, then reads the database under: r's
// own, ended refusalMargin before the HTTP write timeout, and for a REPORT
// also at APP_DAV_REPORT_TIMEOUT, which so counts the time the REPORT queues.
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
	if r.Method == methodReport {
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

// refusalMargin is how long before the write timeout a request stops waiting
// to be admitted: a tenth of the timeout and at least a second, which a 503 of
// a few hundred bytes, taken by the socket's send buffer at once, needs far
// less than, but never more than half the timeout, so a short timeout still
// leaves the request time to be admitted.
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

// acquireWithin takes a slot of slots, waiting under ctx when none is free. A
// free slot is taken even once ctx has ended: the deadline bounds a wait, and
// a request that needs none is not refused for capacity it has.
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

// snapshotReleasingWriter ends the request's read snapshot when the final
// response starts: at its first non-informational WriteHeader, Write or Flush,
// before any of it reaches the network.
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
