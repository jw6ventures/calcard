// Package readdeadline records the read deadline net/http sets on each
// connection it serves, so a handler that shortens a connection's read
// deadline for a while can shorten the one net/http set rather than replace
// it. net/http sets APP_HTTP_READ_TIMEOUT as an absolute deadline counted
// from the start of a request's headers; a handler starting its own count
// would give a client that sent its headers slowly more time for its body
// than the server allows a request. It also records a connection a handler
// hijacked, which net/http no longer manages, so the server leaves its
// deadlines to whoever took it.
package readdeadline

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

type contextKey struct{}

// Conn is a connection that records the read deadline last set on it, and
// whether a handler hijacked it.
type Conn struct {
	net.Conn
	// deadline is the recorded read deadline in Unix nanoseconds, 0 for none.
	deadline atomic.Int64
	// watched is set once ConnState has seen the connection, so that its
	// hijacked is known to be kept.
	watched  atomic.Bool
	hijacked atomic.Bool
}

func (c *Conn) record(t time.Time) {
	if t.IsZero() {
		c.deadline.Store(0)
		return
	}
	c.deadline.Store(t.UnixNano())
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	c.record(t)
	return c.Conn.SetReadDeadline(t)
}

func (c *Conn) SetDeadline(t time.Time) error {
	c.record(t)
	return c.Conn.SetDeadline(t)
}

// ReadDeadline is the read deadline last set on the connection, the zero
// time when it has none.
func (c *Conn) ReadDeadline() time.Time {
	if n := c.deadline.Load(); n != 0 {
		return time.Unix(0, n)
	}
	return time.Time{}
}

// CloseWrite half-closes the connection as the one it wraps does: net/http
// closes a connection it refuses to reuse with CloseWrite, so the client
// reads the response before the connection is reset.
func (c *Conn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// ReadFrom keeps the wrapped connection's ReadFrom, which net/http uses to
// send a response body with sendfile.
func (c *Conn) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(c.Conn, r)
}

type listener struct {
	net.Listener
}

func (l listener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &Conn{Conn: conn}, nil
}

// Listener wraps l so each connection it accepts records its read deadline.
func Listener(l net.Listener) net.Listener {
	return listener{Listener: l}
}

// ConnContext is an http.Server ConnContext that makes a connection accepted
// by Listener available to Current.
func ConnContext(ctx context.Context, c net.Conn) context.Context {
	if conn, ok := c.(*Conn); ok {
		return context.WithValue(ctx, contextKey{}, conn)
	}
	return ctx
}

// Current is the read deadline last set on the connection ctx's request
// arrived on, the zero time when it has none, and false when the connection
// does not record it. Over HTTP/1.x that is the request's own deadline, which
// net/http sets as it starts reading each request; an HTTP/2 connection
// carries many requests and times each separately, so its deadline says
// nothing of one request's.
func Current(ctx context.Context) (time.Time, bool) {
	conn, ok := ctx.Value(contextKey{}).(*Conn)
	if !ok {
		return time.Time{}, false
	}
	return conn.ReadDeadline(), true
}

// ConnState is an http.Server ConnState that records a connection accepted
// by Listener as watched from its first state, and as hijacked once net/http
// hands it to a handler.
func ConnState(c net.Conn, state http.ConnState) {
	conn, ok := c.(*Conn)
	if !ok {
		return
	}
	conn.watched.Store(true)
	if state == http.StateHijacked {
		conn.hijacked.Store(true)
	}
}

// Hijacked reports whether a handler hijacked the connection ctx's request
// arrived on, and whether that is known at all: only for a connection
// accepted through Listener, on a server with both ConnContext and ConnState
// installed. Otherwise its hijack cannot be told.
func Hijacked(ctx context.Context) (hijacked, known bool) {
	conn, ok := ctx.Value(contextKey{}).(*Conn)
	if !ok || !conn.watched.Load() {
		return false, false
	}
	return conn.hijacked.Load(), true
}
