package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

const (
	pgUniqueViolation     = "23505"
	pgForeignKeyViolation = "23503"
	pgMigrationLock       = 7_140_518_831 // any number that no other program uses
)

// OpenPostgres connects to PostgreSQL and brings the schema up to date.
func OpenPostgres(ctx context.Context, connString string) (*Store, error) {
	config, err := pgx.ParseConfig(connString)
	if err != nil {
		return nil, errors.New("storage: invalid PostgreSQL connection string") // err may show the password
	}
	config.ConnectTimeout = dialTimeout
	config.RuntimeParams["application_name"] = "gomqtt"
	return open(ctx, stdlib.OpenDB(*config), postgresDialect)
}

var postgresDialect = dialect{
	name: "postgres",
	migrationsTable: `CREATE TABLE IF NOT EXISTS gomqtt_schema_migrations (
		version text PRIMARY KEY, applied_at timestamptz NOT NULL)`,
	regexp: "~",
	rebind: func(query string) string {
		var b strings.Builder
		n := 0
		for _, r := range query {
			if r != '?' {
				b.WriteRune(r)
				continue
			}
			n++
			b.WriteString("$" + strconv.Itoa(n))
		}
		return b.String()
	},
	upsert: func(keys, columns []string) string {
		sets := make([]string, len(columns))
		for i, column := range columns {
			sets[i] = column + " = EXCLUDED." + column
		}
		return fmt.Sprintf(" ON CONFLICT (%s) DO UPDATE SET %s", strings.Join(keys, ", "), strings.Join(sets, ", "))
	},
	violation: func(err error) constraint {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			switch pgErr.Code {
			case pgUniqueViolation:
				return uniqueConstraint
			case pgForeignKeyViolation:
				return foreignKey
			}
		}
		return noConstraint
	},
	refused: func(err error) bool {
		var pgErr *pgconn.PgError
		// Classes 22 (data exception), 23 (constraint) and 54 (program limit).
		return errors.As(err, &pgErr) && len(pgErr.Code) == 5 && slices.Contains([]string{"22", "23", "54"}, pgErr.Code[:2])
	},
	alreadyDone: func(error) bool { return false }, // an interrupted migration is rolled back
	lock: func(ctx context.Context, conn *sql.Conn) error {
		ctx, cancel := context.WithTimeout(ctx, migrationLockSeconds*time.Second)
		defer cancel()
		_, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", int64(pgMigrationLock))
		return err
	},
	unlock: func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, "SELECT pg_advisory_unlock($1)", int64(pgMigrationLock))
		return err
	},
}
