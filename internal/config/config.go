package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	pathpkg "path"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddr   string
	BaseURL      string
	CommunityURL string

	DB struct {
		DSN             string
		MaxOpenConns    int
		MaxIdleConns    int
		ConnMaxLifetime time.Duration
		// ConnectTimeout is the connect_timeout given to DSNs that set none
		// themselves, so a server that accepts connections but never answers
		// fails a new connection instead of holding it open for as long as the
		// server stays hung. Zero leaves the DSN unbounded.
		ConnectTimeout time.Duration
		// MaxReadSnapshotConns is how many pool connections DAV read
		// snapshots -- the one read-only transaction each authenticated GET,
		// HEAD, OPTIONS, PROPFIND or REPORT reads in -- may hold at once.
		// It stays below MaxOpenConns, so a burst of DAV reads leaves the
		// rest of the pool to sign-in, writes, the UI and API, and the
		// readiness check; a read past it waits for a slot under its own
		// deadline and is answered 503 when none frees in time.
		MaxReadSnapshotConns int
	}

	HTTP struct {
		ReadTimeout  time.Duration
		WriteTimeout time.Duration
		IdleTimeout  time.Duration
	}

	OAuth struct {
		ClientID     string
		ClientSecret string
		IssuerURL    string
		DiscoveryURL string
		RedirectPath string
	}

	Session struct {
		Secret string
	}

	PrometheusEnabled  bool
	TrustedProxies     []string
	TrafficCaptureFile string

	DAV struct {
		// PropfindInfinityEnabled allows Depth: infinity PROPFIND requests
		// (RFC 4918 §9.1). Enabled by default; when disabled the server
		// refuses them with 403 DAV:propfind-finite-depth, which §9.1.1
		// permits for deployments where deep listings are a DoS concern.
		PropfindInfinityEnabled bool
		// DigestEnabled advertises and accepts HTTP Digest on the DAV
		// endpoints (RFC 7616). It is off by default because Digest verifies
		// against a stored HA1, and an app password issued before Digest
		// existed has none: advertising the scheme to a client that then
		// selects it would answer a valid credential with 401. An app password
		// gains its HA1 when it is issued, or the first time it authenticates
		// over Basic, so a deployment turns this on once its credentials have
		// caught up.
		DigestEnabled bool
		// InsecureBasicEnabled accepts HTTP Basic on the DAV and REST endpoints
		// over plain HTTP, and puts the Basic challenge back in their 401s.
		// RFC 4791 §11 forbids Basic unless TLS is in effect, so it is off by
		// default and every start with it on is logged as a warning: the
		// password and all calendar and contact data cross the network in
		// cleartext.
		InsecureBasicEnabled    bool
		MaxMultistatusResponses int
		MaxMultistatusBytes     int
		// MaxFilterElements bounds how many filter elements one CALDAV:filter or
		// CARDDAV:filter may carry. Every one of them is evaluated against every
		// candidate resource, so an unbounded count is the CPU exhaustion
		// RFC 4791 §11 asks a server to guard against; the two grammars cost the
		// same per element and share the one budget, though which failure they
		// raise past it differs, since RFC 6352 defines no CALDAV:valid-filter
		// counterpart.
		MaxFilterElements int
		// MaxCardDAVQueryBytes bounds the combined serialized filter and
		// address-data metadata evaluated for each contact in a REPORT.
		MaxCardDAVQueryBytes     int
		MaxAddressDataProperties int
		// MaxRequestedProperties bounds how many distinct property names one
		// PROPFIND or REPORT may request through its DAV:prop selectors or, for
		// DAV:expand-property, its DAV:property elements. Every name is answered
		// in every DAV:response, so the list multiplies the work and the
		// multistatus by the number of resources the request reaches. It also
		// bounds the properties one PROPPATCH, MKCALENDAR or extended MKCOL may
		// set or remove, counting a repeated name every time.
		MaxRequestedProperties int
		// MaxReportElementDepth bounds the nesting of the recursive REPORT
		// grammar elements, CALDAV:comp-filter and the CALDAV:comp of
		// CALDAV:calendar-data. RFC 4791's own component tree reaches
		// VCALENDAR -> VEVENT -> VALARM, so the default leaves ample room.
		MaxReportElementDepth int
		// MaxMultigetHrefs bounds the DAV:href count of one calendar-multiget.
		// RFC 4791 §7.9 owes one DAV:response per href, so the report is
		// refused rather than answered over a truncated href list.
		MaxMultigetHrefs int
		// MaxReportCandidateRows bounds how many stored resources one report
		// reads and parses before its matches are declared outside the
		// server's predefined limits.
		MaxReportCandidateRows int
		// SyncHistoryRetention is how far back the server keeps deletion
		// history for incremental sync. It sets two things at once, because
		// they are the same fact: tombstones older than this are pruned, and a
		// DAV:sync-token naming an instant before it is refused with
		// DAV:valid-sync-token so the client falls back to a full
		// synchronization, as RFC 6578 §3.2 provides for. Pruning without that
		// refusal would lose a deletion silently. Zero turns pruning off and
		// leaves every token answerable, at the cost of a table that only
		// grows.
		//
		// The window may be narrowed at will but widened only when no client
		// holds a token older than the previous one: raising it re-admits tokens
		// whose tombstones the old window already pruned, and the deletions
		// between the two windows are then never reported.
		SyncHistoryRetention time.Duration
		// ReportTimeout is how long one REPORT may run before the server
		// stops it and answers DAV:number-of-matches-within-limits (a
		// calendar-multiget answers 507, as it does for its href limit).
		// It is the time the report's queries and its recurrence work share,
		// and is kept below HTTP.WriteTimeout so the answer can still be
		// written. Zero turns the deadline off, as it does for the other DAV
		// limits.
		ReportTimeout time.Duration
		// MaxBufferedBodyBytes bounds the request-body bytes the DAV server
		// holds in memory at once, across every authenticated request that
		// sends a body, read or write. A request reserves the buffer its body
		// is read into before allocating it -- its declared Content-Length,
		// or for a body of unknown length 64 KiB and, once it outgrows that,
		// MaxDAVRequestBodyBytes -- and keeps it until its handler returns;
		// one that finds no room before its admission deadline is answered
		// 503. It is at least MaxDAVRequestBodyBytes, so any one body fits.
		MaxBufferedBodyBytes int64
	}

	// RateLimit holds the per-client-IP token buckets for the auth endpoints
	// and for /dav and /api. Each process keeps its own buckets, so behind a
	// load balancer spreading one client over N replicas the client is
	// admitted up to N times these rates. A rate of 0 turns that limiter off.
	RateLimit struct {
		AuthRPS   float64
		AuthBurst int
		DAVRPS    float64
		DAVBurst  int
	}

	// PprofEnabled exposes net/http/pprof on a dedicated debug listener
	// (PprofAddr). It is off by default and the listener should stay bound to
	// loopback: the profiling handlers leak runtime internals and the
	// profile/trace endpoints are easy denial-of-service vectors.
	PprofEnabled bool
	PprofAddr    string
}

func Load() (*Config, error) {
	cfg := &Config{}

	cfg.ListenAddr = getenvDefault("APP_LISTEN_ADDR", ":8080")
	cfg.BaseURL = getenvDefault("APP_BASE_URL", "http://localhost:8080")
	cfg.CommunityURL = getenvDefault("APP_COMMUNITY_URL", "https://github.com/jw6ventures/calcard/issues")
	cfg.DB.DSN = os.Getenv("APP_DB_DSN")
	var err error
	cfg.DB.MaxOpenConns, err = getenvIntDefault("APP_DB_MAX_OPEN_CONNS", 25)
	if err != nil {
		return nil, err
	}
	cfg.DB.MaxReadSnapshotConns, err = getenvReadSnapshotConns(cfg.DB.MaxOpenConns)
	if err != nil {
		return nil, err
	}
	cfg.DB.MaxIdleConns, err = getenvIntDefault("APP_DB_MAX_IDLE_CONNS", 10)
	if err != nil {
		return nil, err
	}
	cfg.DB.ConnMaxLifetime, err = getenvDurationDefault("APP_DB_CONN_MAX_LIFETIME", 30*time.Minute)
	if err != nil {
		return nil, err
	}
	cfg.DB.ConnectTimeout, err = getenvWindowDefault("APP_DB_CONNECT_TIMEOUT", 5*time.Second)
	if err != nil {
		return nil, err
	}
	cfg.HTTP.ReadTimeout, err = getenvDurationDefault("APP_HTTP_READ_TIMEOUT", 15*time.Second)
	if err != nil {
		return nil, err
	}
	cfg.HTTP.WriteTimeout, err = getenvDurationDefault("APP_HTTP_WRITE_TIMEOUT", 15*time.Second)
	if err != nil {
		return nil, err
	}
	cfg.HTTP.IdleTimeout, err = getenvDurationDefault("APP_HTTP_IDLE_TIMEOUT", 60*time.Second)
	if err != nil {
		return nil, err
	}

	if cfg.DB.DSN == "" {
		host := os.Getenv("APP_DB_HOST")
		name := os.Getenv("APP_DB_NAME")
		user := os.Getenv("APP_DB_USER")
		password := os.Getenv("APP_DB_PASSWORD")
		port := getenvDefault("APP_DB_PORT", "5432")
		sslmode := getenvDefault("APP_DB_SSLMODE", "disable")

		var missing []string
		if host == "" {
			missing = append(missing, "APP_DB_HOST")
		}
		if name == "" {
			missing = append(missing, "APP_DB_NAME")
		}
		if user == "" {
			missing = append(missing, "APP_DB_USER")
		}
		if password == "" {
			missing = append(missing, "APP_DB_PASSWORD")
		}

		if len(missing) == 0 {
			cfg.DB.DSN = fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s", user, password, host, port, name, sslmode)
		}
	}
	cfg.DB.DSN = withDefaultConnectTimeout(cfg.DB.DSN, cfg.DB.ConnectTimeout)

	cfg.OAuth.ClientID = os.Getenv("APP_OAUTH_CLIENT_ID")
	cfg.OAuth.ClientSecret = os.Getenv("APP_OAUTH_CLIENT_SECRET")
	cfg.OAuth.IssuerURL = os.Getenv("APP_OAUTH_ISSUER_URL")
	cfg.OAuth.DiscoveryURL = os.Getenv("APP_OAUTH_DISCOVERY_URL")
	cfg.OAuth.RedirectPath = getenvDefault("APP_OAUTH_REDIRECT_PATH", DefaultOAuthRedirectPath)
	cfg.Session.Secret = os.Getenv("APP_SESSION_SECRET")
	cfg.PrometheusEnabled = getenvBool("APP_PROMETHEUS_ENDPOINT_ENABLED", false)
	cfg.DAV.PropfindInfinityEnabled = getenvBool("APP_DAV_PROPFIND_INFINITY_ENABLED", true)
	cfg.DAV.DigestEnabled = getenvBool("APP_DAV_DIGEST_ENABLED", false)
	cfg.DAV.InsecureBasicEnabled = getenvBool("APP_DAV_INSECURE_BASIC_ENABLED", false)
	cfg.DAV.MaxMultistatusResponses, err = getenvLimitDefault("APP_DAV_MAX_MULTISTATUS_RESPONSES", 10000)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxMultistatusBytes, err = getenvLimitDefault("APP_DAV_MAX_MULTISTATUS_BYTES", 67108864)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxFilterElements, err = getenvLimitDefault("APP_DAV_MAX_FILTER_ELEMENTS", 100)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxCardDAVQueryBytes, err = getenvLimitDefault("APP_DAV_MAX_CARDDAV_QUERY_BYTES", 65536)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxAddressDataProperties, err = getenvLimitDefault("APP_DAV_MAX_ADDRESS_DATA_PROPERTIES", 100)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxRequestedProperties, err = getenvLimitDefault("APP_DAV_MAX_REQUESTED_PROPERTIES", 1000)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxReportElementDepth, err = getenvLimitDefault("APP_DAV_MAX_REPORT_ELEMENT_DEPTH", 20)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxMultigetHrefs, err = getenvLimitDefault("APP_DAV_MAX_MULTIGET_HREFS", 5000)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxReportCandidateRows, err = getenvLimitDefault("APP_DAV_MAX_REPORT_CANDIDATE_ROWS", 50000)
	if err != nil {
		return nil, err
	}
	// 90 days is four times the "3 weeks worth of changes" RFC 6578 §3.2 offers
	// as its own example of a retention a server may hold, so a client syncing
	// anything like regularly is never sent back for a full synchronization.
	cfg.DAV.SyncHistoryRetention, err = getenvWindowDefault("APP_DAV_SYNC_HISTORY_RETENTION", 90*24*time.Hour)
	if err != nil {
		return nil, err
	}
	cfg.DAV.ReportTimeout, err = getenvWindowDefault("APP_DAV_REPORT_TIMEOUT", 10*time.Second)
	if err != nil {
		return nil, err
	}
	cfg.DAV.MaxBufferedBodyBytes, err = getenvBufferedBodyBytes()
	if err != nil {
		return nil, err
	}
	cfg.RateLimit.AuthRPS, err = getenvRateDefault("APP_RATE_LIMIT_AUTH_RPS", DefaultAuthRateLimitRPS)
	if err != nil {
		return nil, err
	}
	cfg.RateLimit.AuthBurst, err = getenvBurstDefault("APP_RATE_LIMIT_AUTH_BURST", DefaultAuthRateLimitBurst)
	if err != nil {
		return nil, err
	}
	cfg.RateLimit.DAVRPS, err = getenvRateDefault("APP_RATE_LIMIT_DAV_RPS", DefaultDAVRateLimitRPS)
	if err != nil {
		return nil, err
	}
	cfg.RateLimit.DAVBurst, err = getenvBurstDefault("APP_RATE_LIMIT_DAV_BURST", DefaultDAVRateLimitBurst)
	if err != nil {
		return nil, err
	}
	cfg.PprofEnabled = getenvBool("APP_PPROF_ENABLED", false)
	cfg.PprofAddr = getenvDefault("APP_PPROF_ADDR", "127.0.0.1:6060")
	cfg.TrustedProxies = getenvList("APP_TRUSTED_PROXIES")
	cfg.TrafficCaptureFile = strings.TrimSpace(os.Getenv("APP_TRAFFIC_CAPTURE_FILE"))

	if cfg.DB.DSN == "" {
		return nil, errors.New("APP_DB_DSN is required (or set APP_DB_HOST, APP_DB_NAME, APP_DB_USER, and APP_DB_PASSWORD)")
	}
	if cfg.OAuth.ClientID == "" || cfg.OAuth.ClientSecret == "" {
		return nil, fmt.Errorf("oauth configuration is required: client id and secret")
	}
	if cfg.OAuth.DiscoveryURL == "" && cfg.OAuth.IssuerURL == "" {
		return nil, errors.New("APP_OAUTH_DISCOVERY_URL or APP_OAUTH_ISSUER_URL is required")
	}
	if cfg.Session.Secret == "" {
		return nil, errors.New("APP_SESSION_SECRET is required")
	}
	if len(cfg.Session.Secret) < 32 {
		return nil, fmt.Errorf("APP_SESSION_SECRET must be at least 32 characters long (got %d)", len(cfg.Session.Secret))
	}
	if err := ValidateOAuthRedirectPath(cfg.OAuth.RedirectPath); err != nil {
		return nil, err
	}
	if err := validateTrustedProxies(cfg.TrustedProxies); err != nil {
		return nil, err
	}

	if len(cfg.TrustedProxies) == 0 {
		fmt.Println("WARNING: No APP_TRUSTED_PROXIES configured. CalCard will trust all proxies - Not recommended for public environments.")
	}

	return cfg, nil
}

// withDefaultConnectTimeout adds connect_timeout to dsn, in whole seconds
// rounded up, unless the operator already chose one in the DSN or through
// PGCONNECT_TIMEOUT. An empty value in a URL's query chooses nothing, as lib/pq
// ignores it.
func withDefaultConnectTimeout(dsn string, timeout time.Duration) string {
	if dsn == "" || timeout <= 0 || os.Getenv("PGCONNECT_TIMEOUT") != "" {
		return dsn
	}
	seconds := strconv.FormatInt(int64((timeout+time.Second-1)/time.Second), 10)
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil || u.Query().Get("connect_timeout") != "" {
			return dsn
		}
		// Editing the text rather than re-encoding u hands the rest of the
		// operator's DSN to lib/pq unchanged.
		beforeFragment, _, _ := strings.Cut(dsn, "#")
		fragment := dsn[len(beforeFragment):]
		address, query, _ := strings.Cut(beforeFragment, "?")
		setting := "connect_timeout=" + seconds
		switch {
		case query == "":
			query = setting
		case u.Query().Has("connect_timeout"):
			// lib/pq reads only the first value of a repeated key, so the
			// default goes ahead of the empty one.
			query = setting + "&" + query
		default:
			query += "&" + setting
		}
		return address + "?" + query + fragment
	}
	// A later keyword overrides an earlier one, so a connect_timeout the
	// operator wrote into a keyword/value DSN still wins over this default.
	return "connect_timeout=" + seconds + " " + dsn
}

// WithDefaultBinaryParameters returns dsn with lib/pq's binary_parameters
// turned on unless dsn sets it itself as lib/pq reads a DSN: a URL by its
// decoded query keys, an empty value setting nothing, and a keyword/value DSN
// by its keywords outside quoted values, of which the later of two wins, so
// the default goes ahead of the DSN's own. The name elsewhere in the DSN, in a
// password or another option's value, chooses nothing. The server's connector
// and the PostgreSQL-backed tests both open their DSNs through it, so the
// tests speak the protocol the server does.
func WithDefaultBinaryParameters(dsn string) (string, error) {
	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		return "binary_parameters=yes " + dsn, nil
	}
	parsed, err := url.Parse(dsn)
	if err != nil {
		return "", err
	}
	query := parsed.Query()
	if query.Get("binary_parameters") != "" {
		return dsn, nil
	}
	query.Set("binary_parameters", "yes")
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

func getenvDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		switch strings.ToLower(v) {
		case "1", "true", "yes", "on":
			return true
		case "0", "false", "no", "off":
			return false
		}
	}
	return def
}

func getenvIntDefault(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", key)
	}
	return n, nil
}

// getenvLimitDefault reads a DAV resource limit, where 0 turns the limit off
// rather than being rejected. Unlimited is carried as math.MaxInt so every
// comparison downstream keeps working without a second "is it set" test.
func getenvLimitDefault(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, where 0 means unlimited", key)
	}
	if n == 0 {
		return math.MaxInt, nil
	}
	return n, nil
}

func getenvDurationDefault(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", key)
	}
	return d, nil
}

// getenvWindowDefault reads a duration where 0 turns the behavior off rather
// than being rejected, which is what getenvLimitDefault does for the integer
// limits. A window carries no unlimited sentinel: zero is the off state every
// reader of it already tests for, since a window that is not enforced is not the
// same thing as one of unbounded length.
func getenvWindowDefault(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s must be a non-negative duration, where 0 turns it off", key)
	}
	return d, nil
}

// Default rate limits, per replica and per client IP. DAV sync clients fan out
// many small PROPFIND and REPORT requests at once, so DAV gets the larger burst.
const (
	DefaultAuthRateLimitRPS   = 5.0
	DefaultAuthRateLimitBurst = 10
	DefaultDAVRateLimitRPS    = 20.0
	DefaultDAVRateLimitBurst  = 100
)

// getenvRateDefault reads a token-bucket refill rate in requests per second.
// Fractions are accepted so an operator can divide a fleet-wide rate across
// replicas, and 0 turns the limiter off, for a deployment that limits at the
// load balancer instead.
func getenvRateDefault(key string, def float64) (float64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || !(f >= 0) || math.IsInf(f, 1) {
		return 0, fmt.Errorf("%s must be a number of requests per second, 0 or more (0 turns the limiter off)", key)
	}
	return f, nil
}

// getenvBurstDefault reads a token-bucket size, which must admit at least one
// request.
func getenvBurstDefault(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	return n, nil
}

// MaxDAVRequestBodyBytes is the largest request body one DAV request may
// send: 10 MiB, the CALDAV:max-resource-size and CARDDAV:max-resource-size the
// server advertises. A larger body is refused 413 (RFC 9110 §15.5.14).
const MaxDAVRequestBodyBytes int64 = 10 << 20

// DefaultDAVMaxBufferedBodyBytes is APP_DAV_MAX_BUFFERED_BODY_BYTES when
// unset: 64 MiB, room for six bodies of the largest size at once, and for
// thousands of the few-kilobyte PROPFIND and REPORT bodies clients send.
const DefaultDAVMaxBufferedBodyBytes int64 = 64 << 20

// getenvBufferedBodyBytes reads APP_DAV_MAX_BUFFERED_BODY_BYTES, the request
// body bytes DAV requests may hold in memory at once. It must be at least
// MaxDAVRequestBodyBytes: a smaller budget could not hold one body the server
// otherwise accepts. There is no unlimited setting, since the bound is what
// keeps a burst of requests from exhausting memory.
func getenvBufferedBodyBytes() (int64, error) {
	const key = "APP_DAV_MAX_BUFFERED_BODY_BYTES"
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return DefaultDAVMaxBufferedBodyBytes, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < MaxDAVRequestBodyBytes {
		return 0, fmt.Errorf("%s must be an integer of at least %d (the 10 MiB a single DAV request body may reach)", key, MaxDAVRequestBodyBytes)
	}
	return n, nil
}

// DefaultReadSnapshotConnsUnboundedPool caps DAV read snapshots when
// APP_DB_MAX_OPEN_CONNS is 0 (no pool limit): the cap the default pool of 25
// gets, so an unbounded pool still never has every one of a burst of DAV
// reads holding a PostgreSQL connection at once.
const DefaultReadSnapshotConnsUnboundedPool = 20

// defaultReadSnapshotConns leaves a fifth of a bounded pool, and at least one
// connection, to everything that is not a DAV read: 20 of the default 25.
func defaultReadSnapshotConns(maxOpenConns int) int {
	if maxOpenConns <= 0 {
		return DefaultReadSnapshotConnsUnboundedPool
	}
	return maxOpenConns - max(1, maxOpenConns/5)
}

// getenvReadSnapshotConns reads APP_DB_MAX_READ_SNAPSHOT_CONNS, the number of
// pool connections DAV read snapshots may hold at once. It must be positive
// and, for a bounded pool, below APP_DB_MAX_OPEN_CONNS: a snapshot holds its
// connection while the request reads, so a cap at the pool size would let a
// burst of DAV reads leave sign-in, writes and the readiness check waiting
// for a connection. A pool of one connection has no room for both and is
// refused.
func getenvReadSnapshotConns(maxOpenConns int) (int, error) {
	const key = "APP_DB_MAX_READ_SNAPSHOT_CONNS"
	if maxOpenConns == 1 {
		return 0, errors.New("APP_DB_MAX_OPEN_CONNS must be 0 (no limit) or at least 2: DAV reads may hold all but one connection, and one must stay free for sign-in, writes and readiness checks")
	}
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return defaultReadSnapshotConns(maxOpenConns), nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	if maxOpenConns > 0 && n >= maxOpenConns {
		return 0, fmt.Errorf("%s (%d) must be below APP_DB_MAX_OPEN_CONNS (%d), so DAV reads never hold every database connection", key, n, maxOpenConns)
	}
	return n, nil
}

func getenvList(key string) []string {
	if v := os.Getenv(key); v != "" {
		var result []string
		for _, item := range strings.Split(v, ",") {
			if trimmed := strings.TrimSpace(item); trimmed != "" {
				result = append(result, trimmed)
			}
		}
		return result
	}
	return nil
}

// DefaultOAuthRedirectPath is where the OAuth callback is served when
// APP_OAUTH_REDIRECT_PATH is unset.
const DefaultOAuthRedirectPath = "/auth/callback"

// ownedRoutePrefixes are the top-level paths the router in internal/http
// serves. A redirect path equal to or beneath one of them would collide with
// that route; the router's tests check every registered route against this.
var ownedRoutePrefixes = []string{
	"/auth", "/dav", "/api", "/healthz", "/readyz", "/metrics", "/.well-known",
	"/principals", "/calendar", "/calendars", "/addressbooks", "/app-passwords",
	"/sessions", "/settings", "/birthdays", "/help", "/onboarding",
}

// ValidateOAuthRedirectPath reports whether path can be served as the OAuth
// callback: a clean absolute path, appended verbatim to APP_BASE_URL as the
// redirect URI, that no other application route claims.
func ValidateOAuthRedirectPath(path string) error {
	if path == DefaultOAuthRedirectPath {
		return nil
	}
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") ||
		strings.ContainsAny(path, "?#{}* \t\r\n\\") || pathpkg.Clean(path) != path {
		return fmt.Errorf("APP_OAUTH_REDIRECT_PATH %q must be a clean absolute path such as %s", path, DefaultOAuthRedirectPath)
	}
	if path == "/" {
		return fmt.Errorf("APP_OAUTH_REDIRECT_PATH %q collides with the dashboard route", path)
	}
	for _, owned := range ownedRoutePrefixes {
		if path == owned || strings.HasPrefix(path, owned+"/") {
			return fmt.Errorf("APP_OAUTH_REDIRECT_PATH %q collides with the application's %s routes", path, owned)
		}
	}
	return nil
}

func validateTrustedProxies(values []string) error {
	for _, value := range values {
		if _, _, err := net.ParseCIDR(value); err == nil {
			continue
		}
		if net.ParseIP(value) == nil {
			return fmt.Errorf("APP_TRUSTED_PROXIES contains invalid IP or CIDR %q", value)
		}
	}
	return nil
}
