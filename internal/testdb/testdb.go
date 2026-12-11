// Package testdb gives each test package its own fresh, migrated database.
// Tests are skipped when MKOBA_TEST_DATABASE_URL isn't set.
package testdb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/weeserious/mkoba/internal/db"
)

func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	admin := os.Getenv("MKOBA_TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("MKOBA_TEST_DATABASE_URL not set; skipping database test")
	}
	ctx := context.Background()
	name := fmt.Sprintf("mkoba_test_%x", rand.Uint64())

	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	conn.Close(ctx)

	u, _ := url.Parse(admin)
	u.Path = "/" + name
	pool, err := db.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		if c, err := pgx.Connect(ctx, admin); err == nil {
			c.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
			c.Close(ctx)
		}
	})
	return pool
}
