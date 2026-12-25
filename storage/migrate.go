package storage

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"time"
)

//go:embed migrations/*/*.sql
var migrationFiles embed.FS

const migrationLockSeconds = 60

// ErrNewerSchema means that a newer broker version already migrated this database.
var ErrNewerSchema = errors.New("database schema is newer than this broker")

type migration struct {
	version    string // file name without .sql
	statements []string
}

func loadMigrations(dialect string) ([]migration, error) {
	dir := path.Join("migrations", dialect)
	entries, err := fs.ReadDir(migrationFiles, dir) // sorted by name, so by date
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	migrations := make([]migration, 0, len(entries))
	for _, entry := range entries {
		raw, err := migrationFiles.ReadFile(path.Join(dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read migration: %w", err)
		}
		m := migration{version: strings.TrimSuffix(entry.Name(), ".sql")}
		for statement := range strings.SplitSeq(string(raw), ";\n") {
			if statement = strings.TrimSpace(statement); statement != "" {
				m.statements = append(m.statements, statement)
			}
		}
		migrations = append(migrations, m)
	}
	return migrations, nil
}

// migrate applies the missing migrations. A database lock keeps two brokers that start at the
// same time from doing it twice.
func (s *Store) migrate(ctx context.Context) (err error) {
	migrations, err := loadMigrations(s.dialect.name)
	if err != nil {
		return err
	}
	conn, err := s.db.Conn(ctx) // the lock belongs to one session
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if err := s.dialect.lock(ctx, conn); err != nil {
		return fmt.Errorf("migrate: lock: %w", err)
	}
	defer func() {
		// The caller's context may be over; the lock must still go before the connection is reused.
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if unlockErr := s.dialect.unlock(unlockCtx, conn); unlockErr != nil {
			err = errors.Join(err, fmt.Errorf("migrate: unlock: %w", unlockErr))
		}
	}()

	applied, err := s.appliedMigrations(ctx, conn)
	if err != nil {
		return err
	}
	for _, version := range applied {
		if !slices.ContainsFunc(migrations, func(m migration) bool { return m.version == version }) {
			return fmt.Errorf("%w: unknown migration %s", ErrNewerSchema, version)
		}
	}
	for _, m := range migrations {
		if slices.Contains(applied, m.version) {
			continue
		}
		if err := s.applyMigration(ctx, conn, m); err != nil {
			return fmt.Errorf("migration %s: %w", m.version, err)
		}
	}
	return nil
}

func (s *Store) appliedMigrations(ctx context.Context, conn *sql.Conn) ([]string, error) {
	if _, err := conn.ExecContext(ctx, s.dialect.migrationsTable); err != nil {
		return nil, fmt.Errorf("create migrations table: %w", err)
	}
	rows, err := conn.QueryContext(ctx, "SELECT version FROM gomqtt_schema_migrations ORDER BY version")
	if err != nil {
		return nil, fmt.Errorf("list migrations: %w", err)
	}
	return collect(rows, func(version *string) []any { return []any{version} })
}

func (s *Store) applyMigration(ctx context.Context, conn *sql.Conn, m migration) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no effect after a commit
	for _, statement := range m.statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil && !s.dialect.alreadyDone(err) {
			return err
		}
	}
	insert := s.dialect.rebind("INSERT INTO gomqtt_schema_migrations (version, applied_at) VALUES (?, ?)")
	if _, err := tx.ExecContext(ctx, insert, m.version, time.Now().UTC()); err != nil {
		return err
	}
	return tx.Commit()
}
