// Package nusadbgorm is a GORM dialector for NusaDB, built on the database/sql driver.
//
// Usage:
//
//	import (
//	    "gorm.io/gorm"
//	    nusadbgorm "github.com/nusadb/go/gorm"
//	)
//
//	db, err := gorm.Open(nusadbgorm.Open("nusadb://nusa-root@127.0.0.1:5678/nusadb"), &gorm.Config{})
package nusadbgorm

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	nusadb "github.com/nusadb/go" // registers the "nusadb" database/sql driver
	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

// Dialector is the GORM dialector for NusaDB.
type Dialector struct {
	DSN  string
	Conn gorm.ConnPool
}

var (
	_ gorm.Dialector                      = Dialector{}
	_ gorm.SavePointerDialectorInterface  = Dialector{}
	_ gorm.ErrorTranslator                = Dialector{}
	_ gorm.Migrator                       = Migrator{}
	_ migrator.BuildIndexOptionsInterface = Migrator{}
	_ clause.Builder                      = literalBuilder{}
	_ clause.Writer                       = literalBuilder{}
)

// Open returns a GORM dialector for the given NusaDB DSN.
func Open(dsn string) gorm.Dialector {
	return Dialector{DSN: dsn}
}

// New returns a GORM dialector using an existing connection pool.
func New(conn gorm.ConnPool) gorm.Dialector {
	return Dialector{Conn: conn}
}

// Name is the dialector name.
func (Dialector) Name() string { return "nusadb" }

// Initialize opens the connection pool and registers GORM's default callbacks.
func (d Dialector) Initialize(db *gorm.DB) error {
	if d.Conn != nil {
		db.ConnPool = d.Conn
	} else {
		conn, err := sql.Open("nusadb", d.DSN)
		if err != nil {
			return err
		}
		db.ConnPool = conn
	}
	callbacks.RegisterDefaultCallbacks(db, &callbacks.Config{
		CreateClauses: []string{"INSERT", "VALUES", "ON CONFLICT", "RETURNING"},
		QueryClauses:  []string{"SELECT", "FROM", "WHERE", "GROUP BY", "ORDER BY", "LIMIT", "FOR"},
		UpdateClauses: []string{"UPDATE", "SET", "FROM", "WHERE", "RETURNING"},
		DeleteClauses: []string{"DELETE", "FROM", "WHERE", "RETURNING"},
	})
	db.ClauseBuilders["LIMIT"] = buildLimit
	db.ClauseBuilders["ON CONFLICT"] = buildOnConflict
	return nil
}

// buildLimit writes LIMIT and OFFSET as plain numbers: the server takes no parameter there, which is
// what GORM would send.
func buildLimit(c clause.Clause, builder clause.Builder) {
	limit, ok := c.Expression.(clause.Limit)
	if !ok {
		return
	}
	if limit.Limit != nil && *limit.Limit >= 0 {
		builder.WriteString("LIMIT ")
		builder.WriteString(strconv.Itoa(*limit.Limit))
	}
	if limit.Offset > 0 {
		if limit.Limit != nil {
			builder.WriteByte(' ')
		}
		builder.WriteString("OFFSET ")
		builder.WriteString(strconv.Itoa(limit.Offset))
	}
}

// Migrator returns a migrator that reads the server's information_schema.
func (d Dialector) Migrator(db *gorm.DB) gorm.Migrator {
	return Migrator{
		migrator.Migrator{
			Config: migrator.Config{
				DB:        db,
				Dialector: d,
				// The server has no INDEX inside CREATE TABLE.
				CreateIndexAfterCreateTable: true,
			},
		},
	}
}

// SavePoint opens a savepoint: what a transaction inside a transaction is.
func (Dialector) SavePoint(tx *gorm.DB, name string) error {
	return tx.Exec("SAVEPOINT " + quoteIdentifier(name)).Error
}

// RollbackTo goes back to a savepoint.
func (Dialector) RollbackTo(tx *gorm.DB, name string) error {
	return tx.Exec("ROLLBACK TO SAVEPOINT " + quoteIdentifier(name)).Error
}

// Translate turns constraint violations into GORM's own errors. GORM calls it when it is configured
// with TranslateError.
func (Dialector) Translate(err error) error {
	var e *nusadb.Error
	if errors.As(err, &e) {
		switch e.Code {
		case "23505":
			return gorm.ErrDuplicatedKey
		case "23503":
			return gorm.ErrForeignKeyViolated
		case "23514":
			return gorm.ErrCheckConstraintViolated
		}
	}
	return err
}

// BindVarTo writes a positional bind marker ($1, $2, …).
func (Dialector) BindVarTo(writer clause.Writer, stmt *gorm.Statement, _ interface{}) {
	writer.WriteByte('$')
	writer.WriteString(fmt.Sprint(len(stmt.Vars)))
}

// QuoteTo writes a name as a quoted identifier. A dot separates the parts of a qualified name, and a
// part that is already properly quoted is kept as it is. Anything else inside a part, quotes
// included, is part of the name: a name that comes from outside can never end the identifier.
func (Dialector) QuoteTo(writer clause.Writer, str string) {
	for i, part := range splitName(str) {
		if i > 0 {
			writer.WriteByte('.')
		}
		if inner, ok := unquoteIdentifier(part); ok {
			part = inner
		}
		writer.WriteString(quoteIdentifier(part))
	}
}

// splitName splits a qualified name at the dots that are not inside a quoted part.
func splitName(name string) []string {
	var parts []string
	start, quoted := 0, false
	for i := 0; i < len(name); i++ {
		switch {
		case name[i] == '"' && (quoted || i == start):
			quoted = !quoted
		case name[i] == '.' && !quoted:
			parts = append(parts, name[start:i])
			start = i + 1
		}
	}
	if quoted {
		// An unbalanced quote quotes nothing.
		return strings.Split(name, ".")
	}
	return append(parts, name[start:])
}

// unquoteIdentifier returns the name inside "…", if s is a well-formed quoted identifier.
func unquoteIdentifier(s string) (string, bool) {
	if len(s) < 3 || s[0] != '"' || s[len(s)-1] != '"' {
		return "", false
	}
	inner := strings.ReplaceAll(s[1:len(s)-1], `""`, "\x00")
	if strings.ContainsRune(inner, '"') {
		return "", false
	}
	return strings.ReplaceAll(inner, "\x00", `"`), true
}

func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

var bindMarker = regexp.MustCompile(`\$(\d+)`)

// Explain renders a statement with its bind values inlined: for logging, and for the values GORM
// puts in DDL.
func (Dialector) Explain(sql string, vars ...interface{}) string {
	return logger.ExplainSQL(sql, bindMarker, `'`, vars...)
}

// DataTypeOf maps a schema field to a NusaDB column type.
func (Dialector) DataTypeOf(field *schema.Field) string {
	switch field.DataType {
	case schema.Bool:
		return "BOOLEAN"
	case schema.Int, schema.Uint:
		size := field.Size
		if field.DataType == schema.Uint {
			size++ // an unsigned value needs one more bit than a signed type of its size has
		}
		integer := "BIGINT"
		switch {
		case size <= 16:
			integer = "SMALLINT"
		case size <= 32:
			integer = "INTEGER"
		}
		if field.AutoIncrement {
			return integer + " GENERATED BY DEFAULT AS IDENTITY"
		}
		return integer
	case schema.Float:
		if field.Precision > 0 {
			if field.Scale > 0 {
				return fmt.Sprintf("NUMERIC(%d, %d)", field.Precision, field.Scale)
			}
			return fmt.Sprintf("NUMERIC(%d)", field.Precision)
		}
		return "FLOAT"
	case schema.String:
		if field.Size > 0 {
			return fmt.Sprintf("VARCHAR(%d)", field.Size)
		}
		return "TEXT"
	case schema.Time:
		if field.Precision > 0 {
			return fmt.Sprintf("TIMESTAMPTZ(%d)", field.Precision)
		}
		return "TIMESTAMPTZ"
	case schema.Bytes:
		return "BYTEA"
	default:
		return string(field.DataType)
	}
}

// DefaultValueOf is what a row of a batch inserts for a field left at its default, when another row
// sets it.
func (Dialector) DefaultValueOf(*schema.Field) clause.Expression {
	return clause.Expr{SQL: "DEFAULT"}
}
