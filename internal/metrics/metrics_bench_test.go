package metrics

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// BenchmarkMiddlewareDistinctPaths drives requests for many distinct DAV
// resources through a chi router shaped like the real one. The series metric is
// the number of label sets the HTTP and DB metrics hold afterwards: it must stay
// constant however many distinct paths are requested, since every series is
// kept in memory for the life of the process.
func BenchmarkMiddlewareDistinctPaths(b *testing.B) {
	const distinctPaths = 1024
	requests := make([]*http.Request, distinctPaths)
	for i := range requests {
		requests[i] = httptest.NewRequest(http.MethodGet, fmt.Sprintf("/dav/calendars/%d/event-%d.ics", i, i), nil)
	}

	r := chi.NewRouter()
	r.Use(Middleware())
	r.Route("/dav", func(r chi.Router) {
		r.Method(http.MethodGet, "/*", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ObserveDBLatency(r.Context(), "calendar_objects.get", time.Now())
			w.WriteHeader(http.StatusOK)
		}))
	})
	resetMetrics()
	rec := httptest.NewRecorder()

	b.ReportAllocs()
	i := 0
	for b.Loop() {
		r.ServeHTTP(rec, requests[i%distinctPaths])
		i++
	}
	b.StopTimer()

	series := testutil.CollectAndCount(httpRequestsTotal) +
		testutil.CollectAndCount(httpRequestDuration) +
		testutil.CollectAndCount(httpErrorsTotal) +
		testutil.CollectAndCount(dbLatency)
	b.ReportMetric(float64(series), "series")
}

// BenchmarkObserveDBLatency measures the per-query cost of resolving the route
// label, which runs for every database query the store issues.
func BenchmarkObserveDBLatency(b *testing.B) {
	newRouter := func(handler http.HandlerFunc) *chi.Mux {
		r := chi.NewRouter()
		r.Use(Middleware())
		r.Route("/api", func(r chi.Router) {
			r.Get("/calendars/{id}/events/{uid}", handler)
		})
		return r
	}
	start := time.Now()

	b.Run("no_request", func(b *testing.B) {
		resetMetrics()
		ctx := context.Background()
		b.ReportAllocs()
		for b.Loop() {
			ObserveDBLatency(ctx, "events.get", start)
		}
	})

	b.Run("during_request", func(b *testing.B) {
		resetMetrics()
		r := newRouter(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			b.ReportAllocs()
			for b.Loop() {
				ObserveDBLatency(ctx, "events.get", start)
			}
		})
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/calendars/1/events/a", nil))
	})

	b.Run("after_request", func(b *testing.B) {
		resetMetrics()
		var ctx context.Context
		r := newRouter(func(w http.ResponseWriter, r *http.Request) {
			ctx = r.Context()
		})
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/calendars/1/events/a", nil))
		b.ReportAllocs()
		for b.Loop() {
			ObserveDBLatency(ctx, "events.get", start)
		}
	})
}
