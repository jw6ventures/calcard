package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// seedLegacyDeadProperties stores count empty dead properties at path
// directly, as data written before the per-resource quotas would be, plus
// extra rows given as name/value pairs.
func seedLegacyDeadProperties(t *testing.T, s *Store, path string, count int, extra ...DeadPropertyMutation) {
	t.Helper()
	ctx := context.Background()
	if count > 0 {
		if _, err := s.pool.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name)
SELECT $1, 'urn:example:', 'p' || lpad(n::text, 5, '0') FROM generate_series(1, $2::int) AS n`, path, count); err != nil {
			t.Fatalf("seed %d properties at %s: %v", count, path, err)
		}
	}
	for _, property := range extra {
		if _, err := s.pool.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml) VALUES ($1, $2, $3, $4)`,
			path, property.NamespaceURI, property.LocalName, property.InnerXML); err != nil {
			t.Fatalf("seed %s at %s: %v", property.LocalName, path, err)
		}
	}
}

// legacyQuotaBreaches are the ways a source stored before the quotas can be
// past one of them: too many properties, too many octets, or a name too long.
var legacyQuotaBreaches = []struct {
	name  string
	count int
	extra []DeadPropertyMutation
}{
	{name: "count", count: MaxDeadPropertiesPerResource + 1},
	{name: "bytes", extra: []DeadPropertyMutation{{NamespaceURI: "urn:example:", LocalName: "big", InnerXML: strings.Repeat("v", MaxDeadPropertyBytesPerResource)}}},
	{name: "name", extra: []DeadPropertyMutation{{NamespaceURI: "urn:example:", LocalName: strings.Repeat("l", MaxDeadPropertyNameBytes)}}},
}

// RFC 4918 §11.5: a COPY of a calendar object whose dead properties its copy
// could not store -- however the source came to hold them -- is refused with
// ErrDeadPropertyQuota naming the source, and leaves nothing at the
// destination. One at the quotas copies whole, and a MOVE, which duplicates
// nothing, is unaffected.
func TestPostgres_CalendarObjectCopyRefusesDeadPropertiesPastQuota(t *testing.T) {
	type objectFixture struct {
		s                     *Store
		sourceCalendarID      int64
		destinationCalendarID int64
		sourcePath, destPath  string
		raw                   string
	}
	setup := func(t *testing.T) objectFixture {
		s := newPostgresStore(t)
		_, sourceCalendarID := newPostgresCalendar(t, s, "copy-quota-source")
		_, destinationCalendarID := newPostgresCalendar(t, s, "copy-quota-destination")
		raw := postgresCalendarObject("source", "Source")
		if _, err := s.PutCalendarObject(context.Background(), CalendarObjectWrite{
			CalendarID: sourceCalendarID, UID: "source", ResourceName: "source", RawICAL: raw, ETag: "source-etag",
		}); err != nil {
			t.Fatalf("seed source event: %v", err)
		}
		return objectFixture{
			s: s, sourceCalendarID: sourceCalendarID, destinationCalendarID: destinationCalendarID,
			sourcePath: fmt.Sprintf("/dav/calendars/%d/source", sourceCalendarID),
			destPath:   fmt.Sprintf("/dav/calendars/%d/copied", destinationCalendarID),
			raw:        raw,
		}
	}
	transfer := func(f objectFixture, operation CalendarObjectTransferOperation) (*CalendarObjectTransferResult, error) {
		return f.s.TransferCalendarObject(context.Background(), CalendarObjectTransfer{
			Operation:               operation,
			SourceCalendarID:        f.sourceCalendarID,
			SourceUID:               "source",
			SourceResourceName:      "source",
			ExpectedSourceETag:      "source-etag",
			DestinationCalendarID:   f.destinationCalendarID,
			DestinationResourceName: "copied",
			Overwrite:               true,
			RawICAL:                 f.raw,
			ETag:                    "copied-etag",
			SourceStatePath:         f.sourcePath,
			DestinationStatePath:    f.destPath,
		})
	}

	for _, breach := range legacyQuotaBreaches {
		t.Run("copy past "+breach.name, func(t *testing.T) {
			f := setup(t)
			seedLegacyDeadProperties(t, f.s, f.sourcePath, breach.count, breach.extra...)
			_, err := transfer(f, CalendarObjectCopy)
			var quota *DeadPropertyCopyQuotaError
			if !errors.Is(err, ErrDeadPropertyQuota) || !errors.As(err, &quota) || !slices.Equal(quota.SourcePaths, []string{f.sourcePath}) {
				t.Fatalf("COPY of a source past the %s quota = %v, want a DeadPropertyCopyQuotaError naming %s", breach.name, err, f.sourcePath)
			}
			if row := loadStoredEventRow(t, f.s, f.destinationCalendarID, "copied"); row != nil {
				t.Fatalf("refused COPY bound the destination: %#v", row)
			}
			if got := deadPropertyCount(t, f.s, f.destPath); got != 0 {
				t.Fatalf("refused COPY stored %d dead properties at the destination", got)
			}
		})
	}

	t.Run("copy at the quota", func(t *testing.T) {
		f := setup(t)
		seedLegacyDeadProperties(t, f.s, f.sourcePath, MaxDeadPropertiesPerResource)
		if _, err := transfer(f, CalendarObjectCopy); err != nil {
			t.Fatalf("COPY of a source at the quota: %v", err)
		}
		if got := deadPropertyCount(t, f.s, f.destPath); got != MaxDeadPropertiesPerResource {
			t.Fatalf("copy stores %d dead properties, want %d", got, MaxDeadPropertiesPerResource)
		}
	})

	t.Run("move past the quota", func(t *testing.T) {
		f := setup(t)
		seedLegacyDeadProperties(t, f.s, f.sourcePath, MaxDeadPropertiesPerResource+1)
		if _, err := transfer(f, CalendarObjectMove); err != nil {
			t.Fatalf("MOVE of a source past the quota: %v", err)
		}
		if got := deadPropertyCount(t, f.s, f.destPath); got != MaxDeadPropertiesPerResource+1 {
			t.Fatalf("moved resource stores %d dead properties, want %d", got, MaxDeadPropertiesPerResource+1)
		}
	})
}

// A collection COPY holds the collection and every member it copies to the
// quotas: one past them refuses the whole COPY with a
// DeadPropertyCopyQuotaError naming each refused source, in order, and
// creates nothing.
func TestPostgres_CalendarCollectionCopyRefusesDeadPropertiesPastQuota(t *testing.T) {
	for _, refused := range []string{"collection", "member"} {
		for _, breach := range legacyQuotaBreaches {
			t.Run(refused+" past "+breach.name, func(t *testing.T) {
				s := newPostgresStore(t)
				fixture := newCollectionTransferFixture(t, s, "collection-copy-quota")
				sourceRoot := calendarCollectionStatePath(fixture.sourceID)
				refusedPath := sourceRoot
				if refused == "member" {
					refusedPath = MemberStatePath(sourceRoot, "plain")
					seedLegacyDeadProperties(t, s, MemberStatePath(sourceRoot, "bom"), MaxDeadPropertiesPerResource)
				}
				seedLegacyDeadProperties(t, s, refusedPath, breach.count, breach.extra...)
				transfer := fixture.transfer(t, s, CalendarCollectionCopy, fixture.members(CalendarCollectionCopy))

				_, err := s.TransferCalendarCollection(context.Background(), transfer)
				var quota *DeadPropertyCopyQuotaError
				if !errors.Is(err, ErrDeadPropertyQuota) || !errors.As(err, &quota) || !slices.Equal(quota.SourcePaths, []string{refusedPath}) {
					t.Fatalf("collection COPY with %s past the %s quota = %v, want a DeadPropertyCopyQuotaError naming %s", refused, breach.name, err, refusedPath)
				}
				var created int
				if err := s.Calendars.(*calendarRepo).pool.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM calendars WHERE slug=$1`, transfer.DestinationSlug).Scan(&created); err != nil {
					t.Fatal(err)
				}
				if created != 0 {
					t.Fatalf("refused collection COPY created %d calendars", created)
				}
			})
		}
	}
}

// Two writes adding a dead property each to a resource one short of
// MaxDeadPropertiesPerResource, made by PROPPATCH on a server whose
// sessions default to REPEATABLE READ, are serialized on the resource's
// path lock and counted under READ COMMITTED (DeadPropertyQuotaTxOptions):
// exactly one is refused and the resource ends at the quota. Under the
// session default, the later write's snapshot, taken by its lock statement
// before the earlier write committed, would count from the same 999 and let
// both through to 1001.
func TestPostgres_DeadPropertyQuotaHoldsUnderRepeatableReadDefault(t *testing.T) {
	baseDB := newPostgresPool(t)
	base := New(baseDB)
	ctx := context.Background()
	var schema string
	if err := baseDB.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	pool, err := sql.Open("postgres", withSessionDefault(t, withSearchPath(t, postgresDSN(t), schema), "default_transaction_isolation", "repeatable read"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	var isolation string
	if err := pool.QueryRowContext(ctx, `SHOW default_transaction_isolation`).Scan(&isolation); err != nil || isolation != "repeatable read" {
		t.Fatalf("session default isolation = %q, %v; want repeatable read", isolation, err)
	}
	s := New(pool)

	path := uniqueDAVCollectionPath("/dav/calendars")
	seedLegacyDeadProperties(t, s, path, MaxDeadPropertiesPerResource-1)

	// The test holds the resource's path lock so both writes start, and take
	// whatever snapshot their first statement takes, before either proceeds.
	holder, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	if err := acquireDAVPathLocks(ctx, holder, path); err != nil {
		t.Fatal(err)
	}
	var holderPID int
	if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatal(err)
	}

	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{{NamespaceURI: "urn:example:race", LocalName: fmt.Sprintf("w%d", i)}})
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var blocked int
		if err := baseDB.QueryRowContext(ctx, `
SELECT COUNT(*) FROM pg_stat_activity
WHERE application_name = $1 AND $2 = ANY(pg_blocking_pids(pid))`, schema, holderPID).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d writes waiting on the path lock, want 2", blocked)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	var refused int
	for _, err := range errs {
		switch {
		case errors.Is(err, ErrDeadPropertyQuota):
			refused++
		case err != nil:
			t.Fatalf("write failed: %v", err)
		}
	}
	if got := deadPropertyCount(t, base, path); refused != 1 || got != MaxDeadPropertiesPerResource {
		t.Fatalf("racing writes at %d: %d refused, %d stored; want 1 refused and %d stored", MaxDeadPropertiesPerResource-1, refused, got, MaxDeadPropertiesPerResource)
	}
}

func postgresDSN(t *testing.T) string {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv(postgresDSNEnv))
	if dsn == "" {
		t.Skipf("%s is unset", postgresDSNEnv)
	}
	return dsn
}

// withSessionDefault adds a run-time parameter every session of the pool
// opened on dsn starts with.
func withSessionDefault(t *testing.T, dsn, key, value string) string {
	t.Helper()
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		parsed, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		query := parsed.Query()
		query.Set(key, value)
		parsed.RawQuery = query.Encode()
		return parsed.String()
	}
	return dsn + " " + key + "='" + value + "'"
}
