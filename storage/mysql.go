package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	mysqlDuplicateColumn = 1060
	mysqlDuplicateEntry  = 1062
	mysqlNoParentRow     = 1452
	mysqlPacketTooLarge  = 1153
	mysqlWrongValue      = 1366
	mysqlCheckViolated   = 3819
	mysqlMigrationLock   = "gomqtt_migrate"
)

// OpenMySQL connects to MySQL 8.0.19 or newer and brings the schema up to date.
func OpenMySQL(ctx context.Context, dsn string) (*Store, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, errors.New("storage: invalid MySQL connection string") // err may show the password
	}
	config.ParseTime = true
	config.Loc = time.UTC
	config.ClientFoundRows = true // an update to the same value still counts as a hit
	config.Timeout = dialTimeout
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, errors.New("storage: invalid MySQL connection settings")
	}
	return open(ctx, sql.OpenDB(connector), mysqlDialect)
}

var mysqlDialect = dialect{
	name: "mysql",
	migrationsTable: `CREATE TABLE IF NOT EXISTS gomqtt_schema_migrations (
		version VARCHAR(255) NOT NULL PRIMARY KEY, applied_at DATETIME(6) NOT NULL)
		ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`,
	regexp: "REGEXP",
	rebind: func(query string) string { return query },
	upsert: func(_, columns []string) string {
		sets := make([]string, len(columns))
		for i, column := range columns {
			sets[i] = column + " = new." + column
		}
		return " AS new ON DUPLICATE KEY UPDATE " + strings.Join(sets, ", ")
	},
	violation: func(err error) constraint {
		var myErr *mysql.MySQLError
		if errors.As(err, &myErr) {
			switch myErr.Number {
			case mysqlDuplicateEntry:
				return uniqueConstraint
			case mysqlNoParentRow:
				return foreignKey
			}
		}
		return noConstraint
	},
	refused: func(err error) bool {
		var myErr *mysql.MySQLError
		if !errors.As(err, &myErr) {
			return errors.Is(err, mysql.ErrPktTooLarge)
		}
		switch myErr.Number {
		case mysqlPacketTooLarge, mysqlWrongValue, mysqlCheckViolated: // their SQL state is too general
			return true
		}
		class := string(myErr.SQLState[:2])
		return class == "22" || class == "23" // data exception, constraint
	},
	alreadyDone: func(err error) bool {
		var myErr *mysql.MySQLError
		return errors.As(err, &myErr) && myErr.Number == mysqlDuplicateColumn
	},
	lock: func(ctx context.Context, conn *sql.Conn) error {
		var got sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", mysqlMigrationLock, migrationLockSeconds).Scan(&got); err != nil {
			return err
		}
		if got.Int64 != 1 {
			return fmt.Errorf("another broker holds the lock for more than %d seconds", migrationLockSeconds)
		}
		return nil
	},
	unlock: func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, "DO RELEASE_LOCK(?)", mysqlMigrationLock)
		return err
	},
}
