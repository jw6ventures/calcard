package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func resetMetrics() {
	httpRequestsTotal.Reset()
	httpErrorsTotal.Reset()
	httpRequestDuration.Reset()
	dbLatency.Reset()
}

// seriesRoutes returns the route label of every series the named metric family
// currently holds whose labels include all of match, sorted.
func seriesRoutes(t *testing.T, family string, match map[string]string) []string {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	routes := []string{}
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if matchesLabels(labels, match) {
				routes = append(routes, labels["route"])
			}
		}
	}
	sort.Strings(routes)
	return routes
}

func matchesLabels(labels, match map[string]string) bool {
	for name, value := range match {
		if labels[name] != value {
			return false
		}
	}
	return true
}

func observeDB(operation string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ObserveDBLatency(r.Context(), operation, time.Now())
			next.ServeHTTP(w, r)
		})
	}
}

// newInstrumentedRouter mirrors the shapes internal/http registers: the metrics
// middleware on the root mux, a plain route with a URL parameter, a Route
// sub-router with its own middleware, and the /dav/* wildcard behind a Group.
func newInstrumentedRouter() *chi.Mux {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ObserveDBLatency(r.Context(), "handler.query", time.Now())
		w.WriteHeader(http.StatusOK)
	})
	chi.RegisterMethod("PROPFIND")

	r := chi.NewRouter()
	r.Use(Middleware())
	r.Get("/calendars/{id}/events.json", ok)
	r.Route("/api", func(r chi.Router) {
		r.Use(observeDB("api.auth"))
		r.Get("/calendars/{id}", ok)
	})
	r.Route("/dav", func(r chi.Router) {
		r.Group(func(r chi.Router) {
			r.Use(observeDB("dav.auth"))
			r.Method(http.MethodGet, "/*", ok)
			r.Method("PROPFIND", "/*", ok)
		})
	})
	return r
}

func serve(h http.Handler, method, target string) int {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, nil))
	return rec.Code
}

func TestMiddlewareLabelsRequestsWithTheMatchedRoutePattern(t *testing.T) {
	resetMetrics()
	router := newInstrumentedRouter()

	requests := []struct {
		method, target string
		status         int
	}{
		{http.MethodGet, "/calendars/1/events.json", http.StatusOK},
		{http.MethodGet, "/calendars/2/events.json", http.StatusOK},
		{http.MethodGet, "/calendars/3/events.json?start=2026-01-01", http.StatusOK},
		{http.MethodGet, "/api/calendars/7", http.StatusOK},
		{http.MethodGet, "/api/calendars/8", http.StatusOK},
		{http.MethodGet, "/dav/calendars/123/abc.ics", http.StatusOK},
		{http.MethodGet, "/dav/calendars/456/def.ics", http.StatusOK},
		{"PROPFIND", "/dav/addressbooks/9/", http.StatusOK},
		{http.MethodGet, "/no/such/path/1", http.StatusNotFound},
		{http.MethodGet, "/no/such/path/2", http.StatusNotFound},
		{http.MethodDelete, "/calendars/1/events.json", http.StatusMethodNotAllowed},
	}
	for _, req := range requests {
		if got := serve(router, req.method, req.target); got != req.status {
			t.Fatalf("%s %s = %d, want %d", req.method, req.target, got, req.status)
		}
	}

	wantRoutes := []string{
		"/api/calendars/{id}",
		"/calendars/{id}/events.json",
		"/dav/*",
		"/dav/*",
		unmatchedRoute,
		unmatchedRoute,
	}
	for _, family := range []string{"calcard_http_requests_total", "calcard_http_request_duration_seconds"} {
		if got := seriesRoutes(t, family, nil); !reflect.DeepEqual(got, wantRoutes) {
			t.Fatalf("%s routes = %q, want %q", family, got, wantRoutes)
		}
	}

	counts := []struct {
		method, route string
		want          float64
	}{
		{http.MethodGet, "/calendars/{id}/events.json", 3},
		{http.MethodGet, "/api/calendars/{id}", 2},
		{http.MethodGet, "/dav/*", 2},
		{"PROPFIND", "/dav/*", 1},
		{http.MethodGet, unmatchedRoute, 2},
		{http.MethodDelete, unmatchedRoute, 1},
	}
	for _, c := range counts {
		if got := testutil.ToFloat64(httpRequestsTotal.WithLabelValues(c.method, c.route)); got != c.want {
			t.Errorf("requests{%s,%s} = %v, want %v", c.method, c.route, got, c.want)
		}
	}
}

func TestMiddlewareLabelsAnUnmatchedPathUnderASubrouterWithItsMountPattern(t *testing.T) {
	resetMetrics()
	router := newInstrumentedRouter()

	for _, target := range []string{"/api/unknown/1", "/api/unknown/2"} {
		if got := serve(router, http.MethodGet, target); got != http.StatusNotFound {
			t.Fatalf("GET %s = %d", target, got)
		}
	}

	want := []string{"/api/*"}
	if got := seriesRoutes(t, "calcard_http_requests_total", nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("routes = %q, want %q", got, want)
	}
}

func TestObserveDBLatencyDuringARequestUsesTheRoutePattern(t *testing.T) {
	resetMetrics()
	router := newInstrumentedRouter()

	for _, req := range [][2]string{
		{http.MethodGet, "/calendars/1/events.json"},
		{http.MethodGet, "/calendars/2/events.json"},
		{http.MethodGet, "/api/calendars/7"},
		{http.MethodGet, "/api/calendars/8"},
		{http.MethodGet, "/dav/calendars/123/abc.ics"},
		{"PROPFIND", "/dav/addressbooks/9/"},
	} {
		if got := serve(router, req[0], req[1]); got != http.StatusOK {
			t.Fatalf("%s %s = %d", req[0], req[1], got)
		}
	}

	tests := []struct {
		operation string
		want      []string
	}{
		{"handler.query", []string{"/api/calendars/{id}", "/calendars/{id}/events.json", "/dav/*"}},
		// A Route sub-router's middleware runs before the sub-router matches, so
		// only the mount pattern is known; a Group's middleware runs after.
		{"api.auth", []string{"/api/*"}},
		{"dav.auth", []string{"/dav/*"}},
	}
	for _, tt := range tests {
		got := seriesRoutes(t, "calcard_db_latency_seconds", map[string]string{"operation": tt.operation})
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("db latency routes for %s = %q, want %q", tt.operation, got, tt.want)
		}
	}
}

func TestObserveDBLatencyWithoutARequestIsUnknown(t *testing.T) {
	resetMetrics()

	ObserveDBLatency(context.Background(), "job.cleanup", time.Now().Add(-time.Second))

	want := []string{unknownRoute}
	if got := seriesRoutes(t, "calcard_db_latency_seconds", nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("routes = %q, want %q", got, want)
	}
}

// chi resets its route context and returns it to a pool once the root mux
// returns, so an observation made later with the request's context must not
// read it. Run with -race: the concurrent requests reuse the pooled context.
func TestObserveDBLatencyAfterTheRequestFinishedUsesItsRoute(t *testing.T) {
	tests := []struct {
		name       string
		panics     bool
		wantStatus int
	}{
		{name: "handler returned", wantStatus: http.StatusOK},
		{name: "handler panicked", panics: true, wantStatus: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetMetrics()

			release := make(chan struct{})
			observed := make(chan struct{})
			r := chi.NewRouter()
			r.Use(middleware.Recoverer)
			r.Use(Middleware())
			r.Get("/sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
				ctx := r.Context()
				go func() {
					defer close(observed)
					<-release
					ObserveDBLatency(ctx, "session.touch", time.Now())
				}()
				if tt.panics {
					panic("handler failed")
				}
				w.WriteHeader(http.StatusOK)
			})
			r.Get("/other/{a}/{b}", func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
			})

			if got := serve(r, http.MethodGet, "/sessions/abc"); got != tt.wantStatus {
				t.Fatalf("GET /sessions/abc = %d, want %d", got, tt.wantStatus)
			}

			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range 50 {
						serve(r, http.MethodGet, "/other/x/y")
					}
				}()
			}
			close(release)
			<-observed
			wg.Wait()

			want := []string{"/sessions/{id}"}
			got := seriesRoutes(t, "calcard_db_latency_seconds", map[string]string{"operation": "session.touch"})
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("routes = %q, want %q", got, want)
			}
		})
	}
}

func TestMiddlewareRecordsRequestID(t *testing.T) {
	resetMetrics()

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(Middleware())
	r.Post("/api/calendars/{id}", func(w http.ResponseWriter, r *http.Request) {
		if got := RequestIDFromContext(r.Context()); got == "" || got != middleware.GetReqID(r.Context()) {
			t.Errorf("RequestIDFromContext() = %q, want %q", got, middleware.GetReqID(r.Context()))
		}
		w.WriteHeader(http.StatusCreated)
	})

	if got := serve(r, http.MethodPost, "/api/calendars/42"); got != http.StatusCreated {
		t.Fatalf("POST /api/calendars/42 = %d", got)
	}
	if got := testutil.ToFloat64(httpRequestsTotal.WithLabelValues(http.MethodPost, "/api/calendars/{id}")); got != 1 {
		t.Fatalf("request count = %v", got)
	}
}

func TestMiddlewareCountsServerErrorsOnly(t *testing.T) {
	resetMetrics()

	r := chi.NewRouter()
	r.Use(Middleware())
	r.Post("/boom/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	r.Post("/created/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})

	serve(r, http.MethodPost, "/boom/1")
	serve(r, http.MethodPost, "/created/1")

	want := []string{"/boom/{id}"}
	if got := seriesRoutes(t, "calcard_http_errors_total", nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("error routes = %q, want %q", got, want)
	}
	if got := testutil.ToFloat64(httpErrorsTotal.WithLabelValues(http.MethodPost, "/boom/{id}", "500")); got != 1 {
		t.Fatalf("error count = %v", got)
	}
}
