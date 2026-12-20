package dav

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
	"github.com/lib/pq"
)

// rowBytesCounter counts the octets of the column values PostgreSQL returns,
// so a benchmark can tell a read of a stored body from a read of its length.
type rowBytesCounter struct{ total atomic.Int64 }

func (c *rowBytesCounter) add(values []driver.Value) {
	for _, value := range values {
		switch v := value.(type) {
		case []byte:
			c.total.Add(int64(len(v)))
		case string:
			c.total.Add(int64(len(v)))
		}
	}
}

type rowBytesConnector struct {
	base    driver.Connector
	counter *rowBytesCounter
}

func (c rowBytesConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &rowBytesConn{Conn: conn, counter: c.counter}, nil
}

func (c rowBytesConnector) Driver() driver.Driver { return c.base.Driver() }

type rowBytesConn struct {
	driver.Conn
	counter *rowBytesCounter
}

func (c *rowBytesConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return &rowBytesRows{Rows: rows, counter: c.counter}, nil
}

func (c *rowBytesConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *rowBytesConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	stmt, err := c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return &rowBytesStmt{Stmt: stmt, counter: c.counter}, nil
}

func (c *rowBytesConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func (c *rowBytesConn) CheckNamedValue(nv *driver.NamedValue) error {
	return c.Conn.(driver.NamedValueChecker).CheckNamedValue(nv)
}

func (c *rowBytesConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}

func (c *rowBytesConn) IsValid() bool { return c.Conn.(driver.Validator).IsValid() }

func (c *rowBytesConn) Ping(ctx context.Context) error { return c.Conn.(driver.Pinger).Ping(ctx) }

type rowBytesStmt struct {
	driver.Stmt
	counter *rowBytesCounter
}

func (s *rowBytesStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.Stmt.(driver.StmtExecContext).ExecContext(ctx, args)
}

func (s *rowBytesStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := s.Stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
	if err != nil {
		return nil, err
	}
	return &rowBytesRows{Rows: rows, counter: s.counter}, nil
}

type rowBytesRows struct {
	driver.Rows
	counter *rowBytesCounter
}

func (r *rowBytesRows) Next(dest []driver.Value) error {
	if err := r.Rows.Next(dest); err != nil {
		return err
	}
	r.counter.add(dest)
	return nil
}

// ownerCalendarWriteBench is a PostgreSQL store counting every statement and
// the octets of every value read, holding one calendar its owner writes to.
type ownerCalendarWriteBench struct {
	h          *DavServer
	database   *store.Store
	owner      *store.User
	calendarID int64
	collection string
	queries    *davQueryCounter
	rowBytes   *rowBytesCounter
}

func newOwnerCalendarWriteBench(b *testing.B) *ownerCalendarWriteBench {
	b.Helper()
	connector, err := pq.NewConnector(pgtest.Schema(b, "calcard_dav_bench"))
	if err != nil {
		b.Fatalf("open PostgreSQL schema: %v", err)
	}
	queries := &davQueryCounter{}
	rowBytes := &rowBytesCounter{}
	pool := sql.OpenDB(countingConnector{base: rowBytesConnector{base: connector, counter: rowBytes}, counter: queries})
	b.Cleanup(func() { pool.Close() })
	pgtest.ApplyFile(b, pool, pgtest.RepoPath(b, "db.sql"))
	database := store.New(pool)
	owner, err := database.Users.UpsertOAuthUser(b.Context(), "bench-owner", "bench-owner@example.test", "Bench Owner", "Bench")
	if err != nil {
		b.Fatalf("create user: %v", err)
	}
	calendar, err := database.Calendars.Create(b.Context(), store.Calendar{UserID: owner.ID, Name: "Bench"})
	if err != nil {
		b.Fatalf("create calendar: %v", err)
	}
	return &ownerCalendarWriteBench{
		h:          NewDavServer(Options{Store: database}),
		database:   database,
		owner:      owner,
		calendarID: calendar.ID,
		collection: fmt.Sprintf("/dav/calendars/%d/", calendar.ID),
		queries:    queries,
		rowBytes:   rowBytes,
	}
}

// storeEvent stores the event uid holding raw, as another client would.
func (bench *ownerCalendarWriteBench) storeEvent(b *testing.B, uid, raw string) {
	b.Helper()
	if _, err := bench.database.Events.Upsert(b.Context(), store.Event{CalendarID: bench.calendarID, UID: uid, ResourceName: uid, RawICAL: raw, ETag: "e-" + uid}); err != nil {
		b.Fatalf("create event %s: %v", uid, err)
	}
}

func (bench *ownerCalendarWriteBench) reset() {
	bench.queries.reset()
	bench.rowBytes.total.Store(0)
}

func (bench *ownerCalendarWriteBench) report(b *testing.B, ops int) {
	b.ReportMetric(float64(bench.queries.count())/float64(ops), "queries/op")
	b.ReportMetric(float64(bench.rowBytes.total.Load())/float64(ops), "row-bytes/op")
}

// largeCalendarObject is an event uid whose body is about size octets.
func largeCalendarObject(uid string, size int) string {
	line := "X-BENCH-PAD:" + strings.Repeat("x", 60)
	pad := make([]string, 0, size/(len(line)+2)+1)
	for range cap(pad) {
		pad = append(pad, line)
	}
	return buildCalendarObject(buildVEvent(uid, append([]string{"DTSTART:20240101T000000Z", "DTEND:20240101T010000Z", "SUMMARY:x"}, pad...)...))
}

func benchmarkOwnerCalendarPutUpdate(b *testing.B, bodySize int) {
	bench := newOwnerCalendarWriteBench(b)
	raw := largeCalendarObject("large", bodySize)
	bench.storeEvent(b, "large", raw)
	target := bench.collection + "large.ics"
	if rr := putResource(bench.h, bench.owner, target, raw, nil); rr.Code != http.StatusNoContent {
		b.Fatalf("PUT status = %d, want 204: %s", rr.Code, rr.Body.String())
	}
	bench.reset()
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		putResource(bench.h, bench.owner, target, raw, nil)
	}
	bench.report(b, b.N)
}

func benchmarkOwnerCalendarDelete(b *testing.B) {
	benchmarkOwnerCalendarDeleteOf(b, buildCalendarObject(buildVEvent("doomed", "DTSTART:20240101T000000Z", "DTEND:20240101T010000Z", "SUMMARY:x")))
}

// benchmarkOwnerCalendarDeleteOf is the owner deleting an event holding raw,
// stored again before each DELETE.
func benchmarkOwnerCalendarDeleteOf(b *testing.B, raw string) {
	bench := newOwnerCalendarWriteBench(b)
	bench.runDeletes(b, bench.collection+"doomed.ics", func() { bench.storeEvent(b, "doomed", raw) })
}

// benchmarkOwnerContactDelete is the owner deleting a contact carrying an
// inline PHOTO of about photoSize octets, stored again before each DELETE.
func benchmarkOwnerContactDelete(b *testing.B, photoSize int) {
	bench := newOwnerCalendarWriteBench(b)
	book, err := bench.database.AddressBooks.Create(b.Context(), store.AddressBook{UserID: bench.owner.ID, Name: "Bench"})
	if err != nil {
		b.Fatalf("create address book: %v", err)
	}
	raw := vCardWithInlinePhoto("doomed", photoSize)
	bench.runDeletes(b, fmt.Sprintf("/dav/addressbooks/%d/doomed.vcf", book.ID), func() {
		if _, err := bench.database.Contacts.Upsert(b.Context(), store.Contact{AddressBookID: book.ID, UID: "doomed", ResourceName: "doomed", RawVCard: raw, ETag: "e-doomed"}); err != nil {
			b.Fatalf("create contact: %v", err)
		}
	})
}

// runDeletes times one owner DELETE of target per iteration, each after
// storeMember, untimed and uncounted, puts the member back.
func (bench *ownerCalendarWriteBench) runDeletes(b *testing.B, target string, storeMember func()) {
	queries, rowBytes := 0, int64(0)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		storeMember()
		bench.reset()
		b.StartTimer()
		if rr := serveDirectAs(bench.h, bench.owner, http.MethodDelete, target, "", ""); rr.Code != http.StatusNoContent {
			b.Fatalf("DELETE status = %d, want 204: %s", rr.Code, rr.Body.String())
		}
		b.StopTimer()
		queries += bench.queries.count()
		rowBytes += bench.rowBytes.total.Load()
		b.StartTimer()
	}
	b.ReportMetric(float64(queries)/float64(b.N), "queries/op")
	b.ReportMetric(float64(rowBytes)/float64(b.N), "row-bytes/op")
}

// BenchmarkLargeCalendarDeleteOwnerStoreRoundTrips is the owner deleting an
// event of about 256 KiB, against PostgreSQL. row-bytes/op is what
// PostgreSQL returned to the server.
func BenchmarkLargeCalendarDeleteOwnerStoreRoundTrips(b *testing.B) {
	benchmarkOwnerCalendarDeleteOf(b, largeCalendarObject("doomed", 256<<10))
}

// BenchmarkLargeContactDeleteOwnerStoreRoundTrips is the owner deleting a
// contact carrying an inline PHOTO of about 256 KiB, against PostgreSQL.
func BenchmarkLargeContactDeleteOwnerStoreRoundTrips(b *testing.B) {
	benchmarkOwnerContactDelete(b, 256<<10)
}

func benchmarkOwnerMemberPropfind(b *testing.B, bodySize int, body string) {
	bench := newOwnerCalendarWriteBench(b)
	bench.storeEvent(b, "large", largeCalendarObject("large", bodySize))
	target := bench.collection + "large.ics"
	if rr := serveDirectAs(bench.h, bench.owner, "PROPFIND", target, "0", body); rr.Code != http.StatusMultiStatus {
		b.Fatalf("PROPFIND status = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	bench.reset()
	b.ReportAllocs()
	for b.Loop() {
		serveDirectAs(bench.h, bench.owner, "PROPFIND", target, "0", body)
	}
	bench.report(b, b.N)
}

// vCardWithInlinePhoto is a contact uid carrying an inline PHOTO of about
// size octets.
func vCardWithInlinePhoto(uid string, size int) string {
	var photo strings.Builder
	photo.WriteString("PHOTO;ENCODING=b;TYPE=JPEG:")
	for photo.Len() < size {
		photo.WriteString("\r\n ")
		photo.WriteString(strings.Repeat("A", 74))
	}
	return buildVCard("3.0", "UID:"+uid, "FN:Bench", photo.String())
}

func benchmarkOwnerContactPutUpdate(b *testing.B, photoSize int) {
	bench := newOwnerCalendarWriteBench(b)
	book, err := bench.database.AddressBooks.Create(b.Context(), store.AddressBook{UserID: bench.owner.ID, Name: "Bench"})
	if err != nil {
		b.Fatalf("create address book: %v", err)
	}
	raw := vCardWithInlinePhoto("large", photoSize)
	if _, err := bench.database.Contacts.Upsert(b.Context(), store.Contact{AddressBookID: book.ID, UID: "large", ResourceName: "large", RawVCard: raw, ETag: "e-large"}); err != nil {
		b.Fatalf("create contact: %v", err)
	}
	target := fmt.Sprintf("/dav/addressbooks/%d/large.vcf", book.ID)
	if rr := putResource(bench.h, bench.owner, target, raw, nil); rr.Code != http.StatusNoContent {
		b.Fatalf("PUT status = %d, want 204: %s", rr.Code, rr.Body.String())
	}
	bench.reset()
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		putResource(bench.h, bench.owner, target, raw, nil)
	}
	bench.report(b, b.N)
}
