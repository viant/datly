package reader

import (
	"context"
	"database/sql"
	"reflect"
	"regexp"
	"strings"

	"github.com/viant/datly/internal/readerlookup"
	"github.com/viant/datly/internal/txread"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlx/io/read/cache"
	xreader "github.com/viant/xdatly/reader"
)

// These dialects resolve quoted and unquoted simple identifiers by the same
// case rules and have no row-level security on ordinary physical tables.
func physicalIdentityDialect(name string) string {
	switch strings.ToLower(name) {
	case "mysql":
		return "mysql"
	case "sqlite", "sqlite3":
		return "sqlite"
	default:
		return ""
	}
}

var simplePhysicalIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9]*$`)

func pinPhysicalMissRoot(ctx context.Context, session *Session, connection *dsql.Connection, input reflect.Value) func() {
	if connection.Tx != nil || connection.Dialect == nil ||
		!readerlookup.CanProveHTTPPhysicalMiss(ctx, session.Component.Key) ||
		queryGuardFor(ctx, session.Component) != nil {
		return nil
	}
	dialect := physicalIdentityDialect(connection.Dialect.Name)
	if dialect == "" || (dialect == "mysql" && !simplePhysicalIdentifier.MatchString(session.Artifact.Root.Connector)) {
		return nil
	}
	lookup := session.emptyLookup.routes[readerlookup.Route(ctx)]
	origin, _, ok := lookup.physicalKey(input)
	if !ok || !simplePhysicalIdentifier.MatchString(origin.Table) || !simplePhysicalIdentifier.MatchString(origin.Column) {
		return nil
	}
	tx, err := connection.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil
	}
	connection.Tx = tx
	return func() {
		if connection.Tx == tx {
			_ = tx.Rollback()
			connection.Tx = nil
		}
	}
}

func (s *Service) provePhysicalIdentityAbsent(ctx context.Context, session *Session, connection dsql.Connection, origin sqlparser.ColumnOrigin, key int64) bool {
	if !simplePhysicalIdentifier.MatchString(origin.Table) || !simplePhysicalIdentifier.MatchString(origin.Column) {
		return false
	}
	dialect := physicalIdentityDialect(connection.Dialect.Name)
	if dialect == "" || connection.Tx == nil {
		return false
	}
	column, err := connection.Dialect.ColumnIdentifier(origin.Column)
	if err != nil {
		return false
	}
	switch dialect {
	case "sqlite":
		table, err := connection.Dialect.TableIdentifier(origin.Table, "main")
		if err != nil {
			return false
		}
		// SQLite resolves temporary names before main. Requiring main's table
		// and excluding a same-named TEMP object proves both source resolution
		// and base table authority on the connection executing the probe.
		statement := `SELECT 1 AS datly_exists WHERE
			EXISTS (SELECT 1 FROM pragma_table_list WHERE schema = 'main' AND name = ? COLLATE NOCASE AND type = 'table')
			AND NOT EXISTS (SELECT 1 FROM pragma_table_list WHERE schema = 'temp' AND name = ? COLLATE NOCASE)
			AND (SELECT COUNT(*) = 1 AND MAX(name COLLATE NOCASE = ?) FROM pragma_table_info(?, 'main') WHERE pk > 0)
			AND NOT EXISTS (SELECT 1 FROM ` + table + " WHERE " + column + " = ?)"
		query := &cache.ParmetrizedQuery{SQL: statement, Args: []any{origin.Table, origin.Table, origin.Column, origin.Table, key}}
		proven, err := s.readIdentityExistence(ctx, session, connection, query)
		return err == nil && proven
	case "mysql":
		return mysqlPhysicalIdentityAbsent(ctx, session, connection, origin, column, key)
	default:
		return false
	}
}

func mysqlPhysicalIdentityAbsent(ctx context.Context, session *Session, connection dsql.Connection, origin sqlparser.ColumnOrigin, column string, key int64) bool {
	// A named connector must match its current schema. We neither infer a
	// schema from an unqualified identifier nor search alternative schemas.
	schema := session.Artifact.Root.Connector
	if !simplePhysicalIdentifier.MatchString(schema) {
		return false
	}
	table, err := connection.Dialect.TableIdentifier(origin.Table, schema)
	if err != nil {
		return false
	}
	release, err := txread.Acquire(ctx, connection.Tx)
	if err != nil {
		return false
	}
	defer release()
	read := func(statement string, args []any, destination ...any) error {
		if guard := queryGuardFor(ctx, session.Component); guard != nil {
			if err := guard(ctx, connection.DB, &xreader.ParameterizedQuery{Query: statement, Args: args}); err != nil {
				return err
			}
		}
		return connection.Tx.QueryRowContext(ctx, statement, args...).Scan(destination...)
	}
	// SHOW CREATE resolves temporary tables on this session. Its two-column
	// base-table result must be CREATE TABLE, never a view or TEMPORARY TABLE.
	var name, ddl string
	if err := read("SHOW CREATE TABLE "+table, nil, &name, &ddl); err != nil ||
		!strings.EqualFold(name, origin.Table) || !strings.HasPrefix(ddl, "CREATE TABLE ") {
		return false
	}
	// Verify schema, identifier folding, relation kind and sole PK inside the
	// same statement as the bound absence check. Limit to MySQL-compatible
	// case modes for simple names and reject server variants with different
	// table/visibility behavior.
	statement := `SELECT 1 WHERE BINARY DATABASE() = BINARY ?
		AND @@lower_case_table_names IN (0, 1, 2)
		AND (VERSION() LIKE '5.7.%' OR VERSION() LIKE '8.%')
		AND @@version_comment LIKE 'MySQL %Server%'
		AND EXISTS (SELECT 1 FROM information_schema.TABLES
			WHERE BINARY TABLE_SCHEMA = BINARY DATABASE()
				AND IF(@@lower_case_table_names = 0, BINARY TABLE_NAME = BINARY ?, BINARY LOWER(TABLE_NAME) = BINARY LOWER(?))
				AND TABLE_TYPE = 'BASE TABLE')
		AND (SELECT COUNT(*) = 1 AND MAX(BINARY LOWER(COLUMN_NAME) = BINARY LOWER(?))
			FROM information_schema.STATISTICS WHERE BINARY TABLE_SCHEMA = BINARY DATABASE()
				AND IF(@@lower_case_table_names = 0, BINARY TABLE_NAME = BINARY ?, BINARY LOWER(TABLE_NAME) = BINARY LOWER(?))
				AND INDEX_NAME = 'PRIMARY')
		AND NOT EXISTS (SELECT 1 FROM ` + table + " WHERE " + column + " = ?)"
	args := []any{schema, origin.Table, origin.Table, origin.Column, origin.Table, origin.Table, key}
	var proven int
	return read(statement, args, &proven) == nil && proven == 1
}
