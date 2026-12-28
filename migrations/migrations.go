// Package migrations embeds the schema for both the control daemon and tests.
package migrations

import (
	"context"
	"embed"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var schema embed.FS

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	files, err := fs.Glob(schema, "*.sql")
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// Gateway, Control and workers can bootstrap the same database together.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(714891025)"); err != nil {
			return err
		}
		for _, name := range files {
			sql, err := schema.ReadFile(name)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
		}
		return nil
	})
}
