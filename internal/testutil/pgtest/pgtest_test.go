package pgtest

import (
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/lib/pq"
)

// The DSN Schema returns turns binary_parameters on, as the server's
// connector does, unless the DSN in DSNEnv sets it itself as lib/pq reads it,
// and still names the test's schema.
//
// The cases are spelled from DSNEnv with any binary_parameters of its own
// removed, so each case alone decides the option. DSNEnv can carry
// credentials, so failures name the case, never a DSN.
func TestSchemaDefaultsBinaryParametersAsLibPQReadsTheDSN(t *testing.T) {
	base := os.Getenv(DSNEnv)
	if base == "" {
		t.Skip(DSNEnv + " is unset")
	}
	parsed, err := url.Parse(base)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
		t.Skip(DSNEnv + " is not a URL; the cases below are spelled from one")
	}
	query := parsed.Query()
	query.Del("binary_parameters")
	parsed.RawQuery = query.Encode()
	base = parsed.String()
	keywords, err := pq.ParseURL(base)
	if err != nil {
		t.Fatalf("convert %s to a keyword/value DSN failed", DSNEnv)
	}
	withQuery := func(option string) string {
		separator := "&"
		if parsed.RawQuery == "" {
			separator = "?"
		}
		return base + separator + option
	}
	for _, tt := range []struct {
		name string
		dsn  string
		want bool
	}{
		{"URL without the option", base, true},
		{"URL turning it off", withQuery("binary_parameters=no"), false},
		{"URL turning it on", withQuery("binary_parameters=yes"), true},
		{"URL turning it off by an encoded key", withQuery("binary%5Fparameters=no"), false},
		{"URL naming it only in another value", withQuery("application_name=binary_parameters"), true},
		{"keywords without the option", keywords, true},
		{"keywords turning it off", keywords + " binary_parameters='no'", false},
		{"keywords naming it only in another value", keywords + " application_name=binary_parameters", true},
		{"keywords naming it only in a quoted value", keywords + " application_name='x binary_parameters=no'", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(DSNEnv, tt.dsn)
			cfg, err := pq.NewConfig(Schema(t, "pgtest_binary_parameters"))
			if err != nil {
				t.Fatal("lib/pq refused the DSN Schema returned")
			}
			if cfg.BinaryParameters != tt.want {
				t.Errorf("BinaryParameters = %v, want %v", cfg.BinaryParameters, tt.want)
			}
			if !strings.HasPrefix(cfg.Runtime["search_path"], "pgtest_binary_parameters_") {
				t.Errorf("search_path = %q, want the test's schema", cfg.Runtime["search_path"])
			}
		})
	}
}
