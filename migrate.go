package queue

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

//go:embed migrations/*.sql
var migrations embed.FS

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9]{0,62}$`)

func schemaName(s string) (string, error) {
	if s == "" {
		s = "queue"
	}
	if !identifier.MatchString(s) || strings.HasPrefix(strings.ToLower(s), "pg_") || strings.EqualFold(s, "information_schema") {
		return "", errors.New("queue: invalid schema name")
	}
	return s, nil
}

func inSchema(name, statement string) string {
	return strings.ReplaceAll(statement, "@schema@", `"`+strings.ReplaceAll(name, `"`, `""`)+`"`)
}

const bootstrap = `CREATE SCHEMA IF NOT EXISTS @schema@;
CREATE TABLE IF NOT EXISTS @schema@.schema_migrations (
    version       bigint PRIMARY KEY,
    checksum      text NOT NULL,
    applied_at    timestamptz NOT NULL DEFAULT now()
);`

// Migrate installs and verifies the embedded queue schema in one transaction.
// Concurrent installations of the same schema are serialized. An empty name
// selects "queue". The caller owns db.
func Migrate(ctx context.Context, db *sql.DB, schema string) error {
	name, err := schemaName(schema)
	if err != nil {
		return err
	}
	if db == nil {
		return errors.New("queue: nil database")
	}
	return transact(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = pg_catalog`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('goloop/queue/' || $1::text, 0))`, name); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, inSchema(name, bootstrap)); err != nil {
			return err
		}
		files, err := migrations.ReadDir("migrations")
		if err != nil {
			return err
		}
		applied, err := migrationHistory(ctx, tx, name)
		if err != nil {
			return err
		}
		if len(applied) > len(files) {
			return errors.New("queue: unknown migration version")
		}
		for i, f := range files {
			version := i + 1
			if !strings.HasPrefix(f.Name(), fmt.Sprintf("%03d_", version)) {
				return fmt.Errorf("queue: missing embedded migration %d", version)
			}
			script, err := migrations.ReadFile("migrations/" + f.Name())
			if err != nil {
				return err
			}
			checksum := fmt.Sprintf("%x", sha256.Sum256(script))
			if i < len(applied) {
				if checksum != applied[i] {
					return fmt.Errorf("queue: migration %d checksum mismatch", version)
				}
				continue
			}
			if _, err := tx.ExecContext(ctx, inSchema(name, string(script))); err != nil {
				return fmt.Errorf("queue: migrate version %d: %w", version, err)
			}
			if _, err := tx.ExecContext(ctx, inSchema(name, `INSERT INTO @schema@.schema_migrations (version, checksum) VALUES ($1, $2)`), version, checksum); err != nil {
				return err
			}
		}
		return nil
	})
}

func migrationHistory(ctx context.Context, tx *sql.Tx, schema string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, inSchema(schema, `SELECT version, checksum FROM @schema@.schema_migrations ORDER BY version`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var history []string
	for rows.Next() {
		var version int64
		var checksum string
		if err := rows.Scan(&version, &checksum); err != nil {
			return nil, err
		}
		if version != int64(len(history)+1) {
			return nil, fmt.Errorf("queue: unexpected migration version %d", version)
		}
		history = append(history, checksum)
	}
	return history, rows.Err()
}

func transact(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
