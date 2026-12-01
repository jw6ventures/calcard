package dav

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
)

// A read snapshot (store.Store.ReadSnapshot) holds one pool connection, so
// how long it lives decides how many DAV reads the pool can carry. It is held
// only while the request reads the database:
//
//   - the request body is read into memory before the snapshot opens, so a
//     client that sends its body slowly holds no connection while it does;
//   - the snapshot ends at the first byte of the response -- WriteHeader,
//     Write or Flush -- so a client that reads its answer slowly, or stops
//     reading and fills the TCP window, holds none while it is written;
//   - at most cfg.DB.MaxReadSnapshotConns snapshots are open at once, below
//     the pool size, so a burst of DAV reads leaves connections to sign-in,
//     writes, the UI and API, and the readiness check.
//
// Every read handler builds its whole answer before writing any of it --
// multistatus bodies are encoded into a buffer, and precondition reads come
// before the status they decide -- so ending the snapshot at the first write
// cuts off no read. A read made after it fails with sql.ErrTxDone.

// beginReadSnapshot reads r's body into memory, waits for a snapshot slot and
// opens the request's read snapshot. It returns the writer and request the
// handler is to use and the function that ends the snapshot, which the
// caller defers. When it cannot open the snapshot it has answered the request
// and reports false.
//
// A REPORT's deadline (APP_DAV_REPORT_TIMEOUT) starts before the wait, so the
// time a REPORT queues for a slot counts against it; every request also waits
// under its own context, which the router ends at the HTTP write timeout. A
// request that gets no slot or connection before its deadline is answered
// 503 with Retry-After (RFC 9110 §15.6.4).
func (h *DavServer) beginReadSnapshot(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, func(), bool) {
	r, err := bufferRequestBody(w, r)
	if err != nil {
		if errors.Is(err, errRequestTooLarge) {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "failed to read body", http.StatusBadRequest)
		}
		return nil, nil, nil, false
	}

	ctx, cancel := r.Context(), context.CancelFunc(func() {})
	if r.Method == "REPORT" {
		if timeout := h.reportTimeout(); timeout > 0 {
			ctx, cancel = context.WithTimeout(ctx, timeout)
		}
	}
	slots := h.readSnapshotSlots()
	if slots != nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			cancel()
			h.logger().Warn("ReadSnapshot", "%s %s waited for a read snapshot slot until its deadline: %v", r.Method, r.URL.Path, context.Cause(ctx))
			writeStatusText(w, http.StatusServiceUnavailable)
			return nil, nil, nil, false
		}
	}
	snapCtx, release, err := h.store.ReadSnapshot(ctx)
	if err != nil {
		if slots != nil {
			<-slots
		}
		cancel()
		if ctx.Err() != nil {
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

// bufferRequestBody reads r's body, within the maxDAVBodyBytes every DAV body
// is held to, and returns a copy of r carrying it from memory, so nothing the
// handler reads from the body afterwards waits on the client. An empty body
// becomes http.NoBody, as a request without one has, and the length becomes
// the one read, which a chunked request did not announce.
func bufferRequestBody(w http.ResponseWriter, r *http.Request) (*http.Request, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return r, nil
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		return r, err
	}
	buffered := r.WithContext(r.Context())
	buffered.ContentLength = int64(len(body))
	if len(body) == 0 {
		buffered.Body = http.NoBody
	} else {
		buffered.Body = io.NopCloser(bytes.NewReader(body))
	}
	return buffered, nil
}

// snapshotReleasingWriter ends the request's read snapshot when the response
// starts: at its first WriteHeader, Write or Flush, before any of it reaches
// the network.
type snapshotReleasingWriter struct {
	http.ResponseWriter
	release func()
}

func (w *snapshotReleasingWriter) WriteHeader(status int) {
	w.release()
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
