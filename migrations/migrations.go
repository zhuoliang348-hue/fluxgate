// Package migrations embeds the schema for both the control daemon and tests.
package migrations

import (
	"context"
	"embed"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var schema embed.FS

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	sql, err := schema.ReadFile("001_init.sql")
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, string(sql))
	return err
}
