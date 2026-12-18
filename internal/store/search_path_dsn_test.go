package store

import (
	"testing"

	"github.com/lib/pq"
)

// withSearchPath turns binary_parameters on unless the DSN sets it itself as
// lib/pq reads it, and keeps the schema and session name it adds.
func TestWithSearchPathDefaultsBinaryParametersAsLibPQReadsTheDSN(t *testing.T) {
	for _, tt := range []struct {
		dsn  string
		want bool
	}{
		{"postgres://u:p@db/app?sslmode=disable", true},
		{"host=db dbname=app", true},
		{"postgres://u:p@db/app?binary_parameters=no", false},
		{"postgres://u:p@db/app?binary_parameters=yes", true},
		{"postgres://u:p@db/app?binary%5Fparameters=no", false},
		{"postgres://u:p@db/app?application_name=binary_parameters", true},
		{"postgres://u:binary_parameters@db/app", true},
		{"host=db binary_parameters='no' dbname=app", false},
		{"host=db password=binary_parameters", true},
		{"host=db application_name='x binary_parameters=no'", true},
	} {
		dsn := withSearchPath(t, tt.dsn, "schema_x")
		cfg, err := pq.NewConfig(dsn)
		if err != nil {
			t.Fatalf("withSearchPath(%q) = %q: %v", tt.dsn, dsn, err)
		}
		if cfg.BinaryParameters != tt.want {
			t.Errorf("withSearchPath(%q): BinaryParameters = %v, want %v", tt.dsn, cfg.BinaryParameters, tt.want)
		}
		if cfg.Runtime["search_path"] != "schema_x" || cfg.ApplicationName != "schema_x" {
			t.Errorf("withSearchPath(%q): search_path %q, application_name %q, want both schema_x", tt.dsn, cfg.Runtime["search_path"], cfg.ApplicationName)
		}
	}
}
