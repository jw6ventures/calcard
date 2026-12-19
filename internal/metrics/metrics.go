package metrics

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ctxKey string

const (
	routeLabelKey   ctxKey = "metrics_route"
	requestIDCtxKey ctxKey = "metrics_request_id"
)

// Route labels are always registered chi patterns or one of these constants,
// never a request path, so the series count stays bounded by the route table.
const (
	unmatchedRoute = "unmatched"
	unknownRoute   = "unknown"
)

var (
	httpRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "calcard_http_requests_total",
		Help: "Total number of HTTP requests processed.",
	}, []string{"method", "route"})

	httpErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "calcard_http_errors_total",
		Help: "Total number of HTTP requests resulting in server errors.",
	}, []string{"method", "route", "status"})

	httpRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "calcard_http_request_duration_seconds",
		Help:    "Histogram of latencies for HTTP requests.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "route", "status"})

	dbLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "calcard_db_latency_seconds",
		Help:    "Histogram of database operation latencies.",
		Buckets: prometheus.DefBuckets,
	}, []string{"operation", "route"})
)

// Middleware records request metrics and enriches the context with labels for downstream instrumentation.
// The route label is the chi pattern the request matched, resolved once the
// handler chain has run, so the middleware may be installed with Use on the
// root mux, before routing happens.
func Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			route := &requestRoute{live: chi.RouteContext(r.Context())}
			// Sealing must also happen when the handler panics: the recovering
			// middleware sits outside this one, and chi pools the route context
			// after it.
			defer route.seal()
			ctx := context.WithValue(r.Context(), routeLabelKey, route)
			if reqID := middleware.GetReqID(r.Context()); reqID != "" {
				ctx = context.WithValue(ctx, requestIDCtxKey, reqID)
			}

			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r.WithContext(ctx))

			label := route.seal()
			status := ww.Status()
			method := r.Method
			duration := time.Since(start).Seconds()
			statusCode := strconv.Itoa(status)

			httpRequestsTotal.WithLabelValues(method, label).Inc()
			httpRequestDuration.WithLabelValues(method, label, statusCode).Observe(duration)
			if status >= http.StatusInternalServerError {
				httpErrorsTotal.WithLabelValues(method, label, statusCode).Inc()
			}
		})
	}
}

// Handler exposes the Prometheus metrics endpoint.
func Handler() http.Handler {
	return promhttp.Handler()
}

// ObserveDBLatency records database latency for a given operation, associating it with request labels when available.
func ObserveDBLatency(ctx context.Context, operation string, start time.Time) {
	route := routeFromContext(ctx)
	dbLatency.WithLabelValues(operation, route).Observe(time.Since(start).Seconds())
}

// RequestIDFromContext extracts the request ID stored by the metrics middleware.
func RequestIDFromContext(ctx context.Context) string {
	if reqID, ok := ctx.Value(requestIDCtxKey).(string); ok {
		return reqID
	}
	return ""
}

func routeFromContext(ctx context.Context) string {
	if route, ok := ctx.Value(routeLabelKey).(*requestRoute); ok {
		return route.label()
	}
	return unknownRoute
}

// requestRoute resolves the route label for observations made with a request's
// context. chi resets its route context and returns it to a pool once the root
// mux's handler chain returns, but a goroutine may still hold the request's
// context after that. The middleware seals the final label before it returns,
// and readers consult the live route context only until then.
type requestRoute struct {
	mu     sync.Mutex
	live   *chi.Context
	final  string
	sealed bool
}

func (r *requestRoute) label() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		return r.final
	}
	return patternLabel(r.live)
}

func (r *requestRoute) seal() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.sealed {
		r.final = patternLabel(r.live)
		r.sealed = true
		r.live = nil
	}
	return r.final
}

func patternLabel(rctx *chi.Context) string {
	if pattern := rctx.RoutePattern(); pattern != "" {
		return pattern
	}
	return unmatchedRoute
}
