package config

import "testing"

func TestPostgresURL(t *testing.T) {
	pooled := PostgresConfig{User: "u", Password: "p", Host: "pgbouncer", Port: 6432, DBName: "synapse", SSLMode: "disable"}
	if got, _ := pooled.URL(); got != "pgx5://u:p@pgbouncer:6432/synapse?sslmode=disable" {
		t.Errorf("without direct_dsn: got %q", got)
	}

	direct := pooled
	direct.DirectDSN = "postgres://u:p@postgres:5432/synapse?sslmode=disable"
	if got, _ := direct.URL(); got != "pgx5://u:p@postgres:5432/synapse?sslmode=disable" {
		t.Errorf("with direct_dsn: got %q", got)
	}

	direct.DirectDSN = "host=postgres dbname=synapse"
	if _, err := direct.URL(); err == nil {
		t.Error("want an error for a direct_dsn that isn't a URL")
	}
}
