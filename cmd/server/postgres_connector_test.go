package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/jw6ventures/calcard/internal/config"
	httpserver "github.com/jw6ventures/calcard/internal/http"
	"github.com/jw6ventures/calcard/internal/store"
)

const (
	protocolVersion3  = 196608
	cancelRequestCode = 80877102
)

// hungPostgres accepts connections the way a SIGSTOPped PostgreSQL does: the
// kernel completes the TCP handshake and takes whatever is sent, and nothing
// ever answers. With answerStartup it first completes the startup handshake,
// so the hang is met by a statement on an established connection instead.
//
// With stallMidAnswer only the first session's backend is hung: it prepares
// statements but does not answer their execution, and once canceled it sends
// the first byte of an error and nothing more. The rest of the server is up,
// so CancelRequests are closed and later sessions are answered.
type hungPostgres struct {
	ln             net.Listener
	answerStartup  bool
	stallMidAnswer bool
	startups       atomic.Int32
	cancelRequests atomic.Int32

	mu      sync.Mutex
	conns   []net.Conn
	stalled net.Conn
}

func startHungPostgres(t *testing.T, answerStartup bool) *hungPostgres {
	t.Helper()
	return serveHungPostgres(t, &hungPostgres{answerStartup: answerStartup})
}

func serveHungPostgres(t *testing.T, s *hungPostgres) *hungPostgres {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s.ln = ln
	go s.serve()
	t.Cleanup(s.close)
	return s
}

func (s *hungPostgres) dsn() string {
	return fmt.Sprintf("postgres://u:p@%s/db?sslmode=disable", s.ln.Addr())
}

func (s *hungPostgres) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		go s.handle(conn)
	}
}

func (s *hungPostgres) handle(conn net.Conn) {
	var header [8]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return
	}
	length := binary.BigEndian.Uint32(header[:4])
	if _, err := io.CopyN(io.Discard, conn, int64(length)-8); err != nil {
		return
	}
	switch binary.BigEndian.Uint32(header[4:]) {
	case cancelRequestCode:
		s.cancelRequests.Add(1)
		if s.stallMidAnswer {
			s.stallCanceledAnswer()
			_ = conn.Close()
			return
		}
	case protocolVersion3:
		session := s.startups.Add(1)
		if s.answerStartup {
			var reply []byte
			reply = appendMessage(reply, 'R', binary.BigEndian.AppendUint32(nil, 0))
			reply = appendMessage(reply, 'K', binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 42), 7))
			reply = appendMessage(reply, 'Z', []byte{'I'})
			if _, err := conn.Write(reply); err != nil {
				return
			}
		}
		if s.stallMidAnswer {
			s.serveSession(conn, session == 1)
			return
		}
	}
	_, _ = io.Copy(io.Discard, conn)
}

// serveSession answers each simple query as empty and each Parse as a
// statement with no parameters or columns, except that a hung session answers
// only Parse.
func (s *hungPostgres) serveSession(conn net.Conn, hung bool) {
	if hung {
		s.mu.Lock()
		s.stalled = conn
		s.mu.Unlock()
	}
	for {
		var header [5]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[1:])
		if _, err := io.CopyN(io.Discard, conn, int64(length)-4); err != nil {
			return
		}
		var reply []byte
		switch kind := header[0]; {
		case kind == 'P':
			reply = appendMessage(reply, '1', nil)
			reply = appendMessage(reply, 't', []byte{0, 0})
			reply = appendMessage(reply, 'n', nil)
			reply = appendMessage(reply, 'Z', []byte{'I'})
		case kind == 'Q' && !hung:
			reply = appendMessage(reply, 'I', nil)
			reply = appendMessage(reply, 'Z', []byte{'I'})
		}
		if _, err := conn.Write(reply); err != nil {
			return
		}
	}
}

func (s *hungPostgres) stallCanceledAnswer() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stalled != nil {
		_, _ = s.stalled.Write([]byte{'E'})
	}
}

func appendMessage(b []byte, kind byte, body []byte) []byte {
	b = append(b, kind)
	b = binary.BigEndian.AppendUint32(b, uint32(len(body)+4))
	return append(b, body...)
}

func (s *hungPostgres) close() {
	_ = s.ln.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, conn := range s.conns {
		_ = conn.Close()
	}
}

// execWithin runs one statement with a context that ends after budget and
// fails the test if the statement is still blocked well past that.
func execWithin(t *testing.T, db *sql.DB, budget, limit time.Duration) (time.Duration, error) {
	t.Helper()
	type result struct {
		elapsed time.Duration
		err     error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		start := time.Now()
		_, err := db.ExecContext(ctx, "SELECT 1")
		done <- result{time.Since(start), err}
	}()
	select {
	case r := <-done:
		return r.elapsed, r.err
	case <-time.After(limit):
		t.Fatalf("statement with a %s context still blocked after %s", budget, limit)
		return 0, nil
	}
}

func TestPostgres_ConnectorAbandonsStartupWhenTheContextEnds(t *testing.T) {
	server := startHungPostgres(t, false)
	db, err := sql.Open(postgresDriverName, server.dsn())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	elapsed, err := execWithin(t, db, 200*time.Millisecond, 5*time.Second)
	if err == nil {
		t.Fatal("statement against a server that never answered startup succeeded")
	}
	if elapsed > time.Second {
		t.Fatalf("startup was abandoned after %s, want close to the 200ms context", elapsed)
	}
}

func TestPostgres_ConnectorReleasesAStatementTheServerNeverAnswers(t *testing.T) {
	server := startHungPostgres(t, true)
	db, err := sql.Open(postgresDriverName, server.dsn())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	elapsed, err := execWithin(t, db, 200*time.Millisecond, 5*time.Second)
	if err == nil {
		t.Fatal("statement the server never answered succeeded")
	}
	if want := 200*time.Millisecond + cancelGrace + 500*time.Millisecond; elapsed > want {
		t.Fatalf("statement was released after %s, want within %s", elapsed, want)
	}
	if got := server.cancelRequests.Load(); got != 1 {
		t.Fatalf("server received %d CancelRequests, want the 1 lib/pq sends", got)
	}
	if got := server.startups.Load(); got != 1 {
		t.Fatalf("server saw %d connections start up, want 1: the released statement must not be retried", got)
	}
}

// Part of an answer is not an answer: the statement is still blocked on the
// rest, so its connection has to be cut all the same.
func TestPostgres_ConnectorReleasesAStatementTheServerAnswersInPart(t *testing.T) {
	const budget = 200 * time.Millisecond
	run := map[string]func(context.Context, *sql.DB) error{
		"direct": func(ctx context.Context, db *sql.DB) error {
			_, err := db.ExecContext(ctx, "SELECT 1")
			return err
		},
		"prepared exec": func(ctx context.Context, db *sql.DB) error {
			stmt, err := db.PrepareContext(context.Background(), "SELECT 1")
			if err != nil {
				return fmt.Errorf("prepare: %w", err)
			}
			_, err = stmt.ExecContext(ctx)
			return err
		},
		"prepared query": func(ctx context.Context, db *sql.DB) error {
			stmt, err := db.PrepareContext(context.Background(), "SELECT 1")
			if err != nil {
				return fmt.Errorf("prepare: %w", err)
			}
			rows, err := stmt.QueryContext(ctx)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
			}
			return rows.Err()
		},
	}
	for name, statement := range run {
		t.Run(name, func(t *testing.T) {
			server := serveHungPostgres(t, &hungPostgres{answerStartup: true, stallMidAnswer: true})
			db, err := sql.Open(postgresDriverName, server.dsn())
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)

			ctx, cancel := context.WithTimeout(context.Background(), budget)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- statement(ctx, db) }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("statement answered only in part succeeded")
				}
			case <-time.After(budget + cancelGrace + 500*time.Millisecond):
				t.Fatalf("statement still blocked %s after its context ended", cancelGrace+500*time.Millisecond)
			}
			if got := server.cancelRequests.Load(); got != 1 {
				t.Fatalf("server received %d CancelRequests, want 1", got)
			}

			if _, err := execWithin(t, db, time.Second, 5*time.Second); err != nil {
				t.Fatalf("statement after the stalled one = %v, want a fresh connection to answer it", err)
			}
			if got := server.startups.Load(); got != 2 {
				t.Fatalf("server saw %d sessions, want the stalled one retired and replaced by 1", got)
			}
		})
	}
}

// Readiness shares one check between probes, so it recovers only once the
// check blocked on the stalled session returns.
func TestReadyzRecoversWhileACanceledSessionStaysStalled(t *testing.T) {
	server := serveHungPostgres(t, &hungPostgres{answerStartup: true, stallMidAnswer: true})
	db, err := sql.Open(postgresDriverName, server.dsn())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	router := httpserver.NewRouter(&config.Config{BaseURL: "http://localhost:8080"}, store.New(db), nil)
	readyz := func() int {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return rec.Code
	}

	if code := readyz(); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz on the stalled session = %d, want 503", code)
	}
	deadline := time.Now().Add(cancelGrace + 2*time.Second)
	for readyz() != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("/readyz still unready with every new session answered")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestInterruptibleConnCutoff(t *testing.T) {
	const grace = 20 * time.Millisecond

	newConn := func(t *testing.T) (*interruptibleConn, net.Conn) {
		t.Helper()
		client, server := net.Pipe()
		t.Cleanup(func() {
			_ = client.Close()
			_ = server.Close()
		})
		// Bounds a read that is wrongly never cut.
		if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatalf("SetDeadline: %v", err)
		}
		return &interruptibleConn{Conn: client}, server
	}

	t.Run("cuts for good a connection that is not kept", func(t *testing.T) {
		c, _ := newConn(t)
		start := time.Now()
		c.interruptAfter(grace)
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read = %v, want a deadline error", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("read was cut after %s, want about %s", elapsed, grace)
		}
		c.keep()
		if err := c.SetDeadline(time.Time{}); err != nil {
			t.Fatalf("SetDeadline: %v", err)
		}
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read after clearing the deadline = %v, want the cut to stand", err)
		}
		if !c.isInterrupted() {
			t.Fatal("cut connection does not report it")
		}
	})

	t.Run("leaves a kept connection alone", func(t *testing.T) {
		c, _ := newConn(t)
		c.interruptAfter(grace)
		c.keep()
		time.Sleep(5 * grace)
		if c.isInterrupted() {
			t.Fatal("kept connection was cut")
		}
	})

	t.Run("can be started again after a keep", func(t *testing.T) {
		c, _ := newConn(t)
		c.interruptAfter(time.Hour)
		c.keep()
		c.interruptAfter(grace)
		start := time.Now()
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(start) > time.Second {
			t.Fatalf("read = %v after %s, want it cut after %s", err, time.Since(start), grace)
		}
	})
}

// A server that is up answers lib/pq's CancelRequest within the grace, so a
// statement whose context ends reports the server's own outcome, and the
// connection is not cut out from under it.
func TestPostgres_ConnectorKeepsLibPQCancellationOnAHealthyServer(t *testing.T) {
	dsn := os.Getenv("CALCARD_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("CALCARD_TEST_POSTGRES_DSN is unset; set it to run the PostgreSQL cancellation test")
	}
	db, err := sql.Open(postgresDriverName, dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = db.ExecContext(ctx, "SELECT pg_sleep(5)")
	elapsed := time.Since(start)
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) || pqErr.Code != "57014" {
		t.Fatalf("canceled statement error = %v, want PostgreSQL's query_canceled", err)
	}
	if elapsed > cancelGrace {
		t.Fatalf("canceled statement took %s, want the server's answer well within the %s grace", elapsed, cancelGrace)
	}
	if _, err := db.ExecContext(context.Background(), "SELECT 1"); err != nil {
		t.Fatalf("statement after a cancellation: %v", err)
	}
}

// lib/pq keeps the connection of a canceled prepared statement, so the cutoff
// its CancelRequest started must not outlive the statement.
func TestPostgres_ConnectorReusesAPreparedStatementAfterACancellation(t *testing.T) {
	dsn := os.Getenv("CALCARD_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("CALCARD_TEST_POSTGRES_DSN is unset; set it to run the PostgreSQL prepared statement test")
	}
	run := map[string]func(context.Context, *sql.Stmt, float64) (int, error){
		"query": func(ctx context.Context, stmt *sql.Stmt, seconds float64) (pid int, err error) {
			err = stmt.QueryRowContext(ctx, seconds).Scan(&pid)
			return pid, err
		},
		"exec": func(ctx context.Context, stmt *sql.Stmt, seconds float64) (int, error) {
			_, err := stmt.ExecContext(ctx, seconds)
			return 0, err
		},
	}
	for name, execute := range run {
		t.Run(name, func(t *testing.T) {
			db, err := sql.Open(postgresDriverName, dsn)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer db.Close()
			ctx := context.Background()
			// A held connection cannot be replaced from the pool, so a cut
			// would fail the statement's next execution.
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("conn: %v", err)
			}
			defer conn.Close()
			stmt, err := conn.PrepareContext(ctx, "SELECT pg_backend_pid() FROM pg_sleep($1)")
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			defer stmt.Close()
			before, err := execute(ctx, stmt, 0)
			if err != nil {
				t.Fatalf("first execution: %v", err)
			}

			canceled, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			var pqErr *pq.Error
			if _, err := execute(canceled, stmt, 5); !errors.As(err, &pqErr) || pqErr.Code != "57014" {
				t.Fatalf("canceled execution error = %v, want PostgreSQL's query_canceled", err)
			}

			// Still running when the canceled execution's grace runs out.
			after, err := execute(ctx, stmt, (cancelGrace + 300*time.Millisecond).Seconds())
			if err != nil {
				t.Fatalf("execution after a cancellation: %v", err)
			}
			if after != before {
				t.Fatalf("statement moved from backend %d to %d, want its connection reused", before, after)
			}
		})
	}
}

// Statements with parameters go out in one round trip, as binary_parameters
// sends them, unless the DSN sets binary_parameters itself, as lib/pq reads
// it: a URL's query keys decoded, a keyword/value DSN's keywords outside its
// quoted values. The name appearing anywhere else in the DSN chooses nothing.
func TestOpenConnectorDefaultsToBinaryParameters(t *testing.T) {
	for _, tt := range binaryParametersDSNCases {
		connector, err := noticeRelayDriver{}.OpenConnector(tt.dsn)
		if err != nil {
			t.Fatalf("OpenConnector(%q): %v", tt.dsn, err)
		}
		if got := connector.(postgresConnector).cfg.BinaryParameters; got != tt.want {
			t.Errorf("OpenConnector(%q) BinaryParameters = %v, want %v", tt.dsn, got, tt.want)
		}
	}
}

var binaryParametersDSNCases = []struct {
	dsn  string
	want bool
}{
	{"postgres://u:p@db/app?sslmode=disable", true},
	{"postgres://u:p@db/app", true},
	{"host=db dbname=app", true},
	{"postgres://u:p@db/app?binary_parameters=no", false},
	{"postgres://u:p@db/app?binary_parameters=yes", true},
	{"postgres://u:p@db/app?binary%5Fparameters=no", false},
	{"postgres://u:p@db/app?binary_parameters=", true},
	{"postgres://u:p@db/app?application_name=binary_parameters", true},
	{"postgres://u:binary_parameters@db/app", true},
	{"host=db binary_parameters=no dbname=app", false},
	{"host=db binary_parameters = 'no' dbname=app", false},
	{"host=db binary_parameters=yes", true},
	{"host=db application_name=binary_parameters", true},
	{"host=db password=binary_parameters", true},
	{"host=db application_name='x binary_parameters=no'", true},
	{`host=db password='it\'s binary_parameters=no'`, true},
}
