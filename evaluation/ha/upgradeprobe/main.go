// Command upgradeprobe starts jw6-go-utils' migration runner, configured as
// CalCard configures it, on a database holding each released schema, with three
// variants of the migration files. See ../upgrade-matrix.sh.
//
//	upgradeprobe <dsn with %s for the database name> <schema dir> <variant dir>...
package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	jw6_utils "github.com/jw6ventures/jw6-go-utils"
	"github.com/jw6ventures/jw6-go-utils/database"
)

func main() {
	if len(os.Args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: upgradeprobe <dsn pattern> <schema dir> <variant dir>...")
		os.Exit(2)
	}
	schemas, err := filepath.Glob(filepath.Join(os.Args[2], "*.sql"))
	if err != nil || len(schemas) == 0 {
		fmt.Fprintln(os.Stderr, "no schemas found:", err)
		os.Exit(2)
	}
	for _, schema := range schemas {
		for _, variant := range os.Args[3:] {
			result, err := upgrade(os.Args[1], schema, variant)
			if err != nil {
				fmt.Fprintln(os.Stderr, "probe failed:", err)
				os.Exit(1)
			}
			fmt.Printf("%-12s %-14s %s\n", filepath.Base(schema), filepath.Base(variant), result)
		}
	}
}

// upgrade loads schema into a new database and reports what startup made of it.
// The returned error is the probe's own; a refused migration is a result.
func upgrade(dsnPattern, schema, migrations string) (string, error) {
	admin, err := sql.Open("postgres", fmt.Sprintf(dsnPattern, "postgres"))
	if err != nil {
		return "", err
	}
	defer admin.Close()
	for _, statement := range []string{"DROP DATABASE IF EXISTS probe", "CREATE DATABASE probe"} {
		if _, err := admin.Exec(statement); err != nil {
			return "", err
		}
	}
	dsn := fmt.Sprintf(dsnPattern, "probe")
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return "", err
	}
	defer db.Close()
	content, err := os.ReadFile(schema)
	if err != nil {
		return "", err
	}
	if _, err := db.Exec(string(content)); err != nil {
		return "", fmt.Errorf("load %s: %w", schema, err)
	}

	manager := database.NewManager(database.Config{
		Driver: "postgres", ConnString: dsn, MigrationsPath: migrations, AppVersion: "v1.3.0",
		SchemaPath: "db.sql", SchemaCheckTable: "users", Logger: &jw6_utils.Utils{LogLevel: jw6_utils.Error},
	})
	startErr := manager.Initialize()
	if startErr == nil {
		manager.Close()
	}
	var version string
	if err := db.QueryRow("SELECT value FROM application WHERE key = 'version'").Scan(&version); err != nil {
		return "", err
	}
	if startErr != nil {
		return fmt.Sprintf("FAILS, left at %s: %v", version, startErr), nil
	}
	return "reaches " + version, nil
}
