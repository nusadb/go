package nusadbgorm

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

// Migrator is GORM's base migrator with the parts that depend on the database replaced: it reads
// the server's information_schema, one view per query, and alters a column one property at a time.
type Migrator struct {
	migrator.Migrator
}

// query reads the catalog, in a dry run too.
func (m Migrator) query(sql string, values ...interface{}) *gorm.DB {
	tx := m.DB.Session(&gorm.Session{NewDB: true})
	tx.DryRun = false
	return tx.Raw(sql, values...)
}

// locate tells the schema and the name a statement's table is found under. The schema is an SQL
// expression when the name does not say it.
func (m Migrator) locate(stmt *gorm.Statement, table string) (schemaName interface{}, name string) {
	if table == stmt.Table && stmt.TableExpr != nil && len(stmt.TableExpr.Vars) == 0 {
		// Table("app.items") keeps the qualified name only here.
		if parts := splitName(stmt.TableExpr.SQL); len(parts) == 2 {
			if s, ok := unquoteIdentifier(parts[0]); ok {
				if t, ok := unquoteIdentifier(parts[1]); ok {
					return s, t
				}
			}
		}
	}
	if parts := splitName(table); len(parts) == 2 {
		for i, part := range parts {
			if inner, ok := unquoteIdentifier(part); ok {
				parts[i] = inner
			}
		}
		return parts[0], parts[1]
	}
	return clause.Expr{SQL: "current_schema()"}, table
}

// count runs a count(*) over the catalog. A failure counts as nothing found, as the methods of
// gorm.Migrator that use it return no error; it is logged like any failed query.
func (m Migrator) count(sql string, values ...interface{}) bool {
	var n int64
	return m.query(sql, values...).Scan(&n).Error == nil && n > 0
}

// CurrentDatabase returns the name of the connected database.
func (m Migrator) CurrentDatabase() (name string) {
	m.query("SELECT current_database()").Scan(&name)
	return
}

// GetTables lists the tables of the current schema.
func (m Migrator) GetTables() (tables []string, err error) {
	err = m.query("SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = ? ORDER BY table_name", "BASE TABLE").Scan(&tables).Error
	return
}

// HasTable reports whether the table backing value exists.
func (m Migrator) HasTable(value interface{}) (found bool) {
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		schemaName, table := m.locate(stmt, stmt.Table)
		found = m.count("SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?", schemaName, table)
		return nil
	})
	return
}

// CreateTable creates the tables of the given models, then their column comments.
func (m Migrator) CreateTable(values ...interface{}) error {
	if err := m.Migrator.CreateTable(values...); err != nil {
		return err
	}
	for _, value := range m.ReorderModels(values, false) {
		err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
			if stmt.Schema == nil {
				return nil
			}
			for _, name := range stmt.Schema.DBNames {
				if field := stmt.Schema.FieldsByDBName[name]; field.Comment != "" && !field.IgnoreMigration {
					if err := m.comment(stmt, field); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// DropTable drops tables, with the foreign keys that point at them from other tables: GORM expects
// its tables to go whatever the order.
func (m Migrator) DropTable(values ...interface{}) error {
	values = m.ReorderModels(values, false)
	for i := len(values) - 1; i >= 0; i-- {
		err := m.RunWithValue(values[i], func(stmt *gorm.Statement) error {
			return m.DB.Session(&gorm.Session{}).Exec("DROP TABLE IF EXISTS ? CASCADE", m.CurrentTable(stmt)).Error
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (m Migrator) comment(stmt *gorm.Statement, field *schema.Field) error {
	return m.DB.Exec("COMMENT ON COLUMN ?.? IS ?",
		m.CurrentTable(stmt), clause.Column{Name: field.DBName}, clause.Expr{SQL: literal(field.Comment)}).Error
}

// --- columns ---

// HasColumn reports whether field (a model field name or raw column name) exists on the table
// backing value.
func (m Migrator) HasColumn(value interface{}, field string) (found bool) {
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		column := field
		if stmt.Schema != nil {
			if f := stmt.Schema.LookUpField(field); f != nil {
				column = f.DBName
			}
		}
		schemaName, table := m.locate(stmt, stmt.Table)
		found = m.count("SELECT count(*) FROM information_schema.columns WHERE table_schema = ? AND table_name = ? AND column_name = ?", schemaName, table, column)
		return nil
	})
	return
}

// AddColumn adds a model's column, with its comment and its unique constraint.
func (m Migrator) AddColumn(value interface{}, name string) error {
	if err := m.Migrator.AddColumn(value, name); err != nil {
		return err
	}
	m.resetPreparedStmts()
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema == nil {
			return nil
		}
		field := stmt.Schema.LookUpField(name)
		if field == nil || field.IgnoreMigration {
			return nil
		}
		if field.Unique {
			if err := m.DB.Migrator().CreateConstraint(value, m.DB.NamingStrategy.UniqueName(stmt.Table, field.DBName)); err != nil {
				return err
			}
		}
		if field.Comment != "" {
			return m.comment(stmt, field)
		}
		return nil
	})
}

// DropColumn drops a column.
func (m Migrator) DropColumn(value interface{}, name string) error {
	defer m.resetPreparedStmts()
	return m.Migrator.DropColumn(value, name)
}

// RenameColumn renames a column.
func (m Migrator) RenameColumn(value interface{}, oldName, newName string) error {
	defer m.resetPreparedStmts()
	return m.Migrator.RenameColumn(value, oldName, newName)
}

// resetPreparedStmts drops the statements cached by GORM's PrepareStmt mode: they were prepared
// against the table as it was.
func (m Migrator) resetPreparedStmts() {
	if prepared, ok := m.DB.ConnPool.(*gorm.PreparedStmtDB); ok {
		prepared.Reset()
	}
}

// identityDefault is the default the catalog shows for an identity or SERIAL column.
var identityDefault = regexp.MustCompile(`^nextval\('.*'\)$`)

// catalogColumn is a row of information_schema.columns.
type catalogColumn struct {
	ColumnName             string
	DataType               string
	UdtName                string
	IsNullable             string
	CharacterMaximumLength sql.NullInt64
	NumericPrecision       sql.NullInt64
	NumericScale           sql.NullInt64
	ColumnDefault          sql.NullString
}

// ColumnTypes describes the columns of the table backing value.
func (m Migrator) ColumnTypes(value interface{}) ([]gorm.ColumnType, error) {
	var result []gorm.ColumnType
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		// What the driver knows of the columns, scan types included. It also makes a missing table
		// an error.
		schemaName, table := m.locate(stmt, stmt.Table)
		name := quoteIdentifier(table)
		if in, ok := schemaName.(string); ok {
			name = quoteIdentifier(in) + "." + name
		}
		tx := m.DB.Session(&gorm.Session{NewDB: true})
		tx.DryRun = false
		rows, err := tx.Table(name).Limit(1).Rows()
		if err != nil {
			return err
		}
		sqlTypes, err := rows.ColumnTypes()
		if closeErr := rows.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return err
		}
		described := make(map[string]*sql.ColumnType, len(sqlTypes))
		for _, t := range sqlTypes {
			described[t.Name()] = t
		}

		var columns []catalogColumn
		if err := m.query("SELECT column_name, data_type, udt_name, is_nullable, character_maximum_length, numeric_precision, numeric_scale, column_default FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position", schemaName, table).Scan(&columns).Error; err != nil {
			return err
		}
		primary, unique, err := m.keyColumns(schemaName, table)
		if err != nil {
			return err
		}
		comments, err := m.comments(schemaName, table)
		if err != nil {
			return err
		}
		for _, c := range columns {
			sqlType, ok := described[c.ColumnName]
			if !ok {
				continue
			}
			columnType := migrator.ColumnType{
				SQLColumnType:    sqlType,
				NameValue:        sql.NullString{String: c.ColumnName, Valid: true},
				DataTypeValue:    sql.NullString{String: shortName(c.typeName()), Valid: true},
				ColumnTypeValue:  sql.NullString{String: c.fullType(), Valid: true},
				NullableValue:    sql.NullBool{Bool: c.IsNullable == "YES", Valid: true},
				PrimaryKeyValue:  sql.NullBool{Bool: primary[c.ColumnName], Valid: true},
				UniqueValue:      sql.NullBool{Bool: unique[c.ColumnName], Valid: true},
				LengthValue:      c.CharacterMaximumLength,
				DecimalSizeValue: c.NumericPrecision,
				ScaleValue:       c.NumericScale,
			}
			if comment, ok := comments[c.ColumnName]; ok {
				columnType.CommentValue = sql.NullString{String: comment, Valid: true}
			}
			generated := c.ColumnDefault.Valid && identityDefault.MatchString(c.ColumnDefault.String)
			columnType.AutoIncrementValue = sql.NullBool{Bool: generated, Valid: true}
			if c.ColumnDefault.Valid && !generated {
				columnType.DefaultValueValue = sql.NullString{String: unquoteLiteral(c.ColumnDefault.String), Valid: true}
			}
			result = append(result, columnType)
		}
		return nil
	})
	return result, err
}

// keyColumns tells the columns of a table's primary key, and those that are unique on their own.
func (m Migrator) keyColumns(schemaName interface{}, table string) (primary, unique map[string]bool, err error) {
	var constraints []struct{ ConstraintName, ConstraintType string }
	if err = m.query("SELECT constraint_name, constraint_type FROM information_schema.table_constraints WHERE table_schema = ? AND table_name = ?", schemaName, table).Scan(&constraints).Error; err != nil {
		return
	}
	var members []struct{ ConstraintName, ColumnName string }
	if err = m.query("SELECT constraint_name, column_name FROM information_schema.key_column_usage WHERE table_schema = ? AND table_name = ?", schemaName, table).Scan(&members).Error; err != nil {
		return
	}
	columns := map[string][]string{}
	for _, member := range members {
		columns[member.ConstraintName] = append(columns[member.ConstraintName], member.ColumnName)
	}
	primary, unique = map[string]bool{}, map[string]bool{}
	for _, c := range constraints {
		of := columns[c.ConstraintName]
		switch {
		case c.ConstraintType == "PRIMARY KEY":
			for _, name := range of {
				primary[name] = true
			}
		case c.ConstraintType == "UNIQUE" && len(of) == 1:
			unique[of[0]] = true
		}
	}
	return
}

func (m Migrator) comments(schemaName interface{}, table string) (map[string]string, error) {
	var found []struct{ ObjectName, Description string }
	err := m.query("SELECT object_name, description FROM information_schema.nusadb_comments WHERE object_type = ? AND object_schema = ? AND table_name = ?", "COLUMN", schemaName, table).Scan(&found).Error
	comments := make(map[string]string, len(found))
	for _, c := range found {
		comments[c.ObjectName] = c.Description
	}
	return comments, err
}

// typeName is the type without its length or precision.
func (c catalogColumn) typeName() string {
	if c.DataType == "ARRAY" {
		// udt_name is the element type behind an underscore.
		return typeNames[strings.TrimPrefix(c.UdtName, "_")] + "[]"
	}
	if name, ok := typeNames[c.DataType]; ok {
		return name
	}
	return c.DataType
}

// shortName is the name a type goes by in a model's tag, where the catalog spells it out.
func shortName(name string) string {
	switch name {
	case "character varying":
		return "varchar"
	case "character":
		return "char"
	case "timestamp without time zone":
		return "timestamp"
	case "timestamp with time zone":
		return "timestamptz"
	case "time without time zone":
		return "time"
	case "time with time zone":
		return "timetz"
	default:
		return name
	}
}

// fullType is the type in the form canonicalType gives one written in a model.
func (c catalogColumn) fullType() string {
	name := c.typeName()
	switch {
	case c.CharacterMaximumLength.Valid:
		return fmt.Sprintf("%s(%d)", name, c.CharacterMaximumLength.Int64)
	case name == "numeric" && c.NumericPrecision.Valid:
		return fmt.Sprintf("numeric(%d,%d)", c.NumericPrecision.Int64, c.NumericScale.Int64)
	default:
		return name
	}
}

// unquoteLiteral gives the text of a default that is a string literal, and any other as it is.
func unquoteLiteral(s string) string {
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		if inner := strings.ReplaceAll(s[1:len(s)-1], "''", "\x00"); !strings.Contains(inner, "'") {
			return strings.ReplaceAll(inner, "\x00", "'")
		}
	}
	return s
}

// typeNames maps the spellings of a type to the one the catalog uses. Only these types are ever
// compared: whether a column is, say, of some enum already is left to the user.
var typeNames = map[string]string{
	"smallint": "smallint", "int2": "smallint",
	"integer": "integer", "int": "integer", "int4": "integer",
	"bigint": "bigint", "int8": "bigint",
	"numeric": "numeric", "decimal": "numeric",
	"float": "double precision", "float8": "double precision", "double precision": "double precision",
	"real": "real", "float4": "real",
	"boolean": "boolean", "bool": "boolean",
	"text":    "text",
	"varchar": "character varying", "character varying": "character varying",
	"char": "character", "character": "character", "bpchar": "character",
	"bytea": "bytea", "uuid": "uuid", "json": "json", "jsonb": "jsonb",
	"date": "date", "interval": "interval",
	"time": "time without time zone", "time without time zone": "time without time zone",
	"timetz": "time with time zone", "time with time zone": "time with time zone",
	"timestamp": "timestamp without time zone", "timestamp without time zone": "timestamp without time zone",
	"timestamptz": "timestamp with time zone", "timestamp with time zone": "timestamp with time zone",
}

var typeForm = regexp.MustCompile(`^([a-z][a-z0-9 ]*?) ?(\([0-9, ]+\))?((?:\[\])?)$`)

// canonicalType writes a type as the catalog does: lower case, one name per type. The fraction digits
// of the time types are left out, since the server does not report them. "" for an unknown type.
func canonicalType(s string) string {
	s = strings.ToLower(strings.Join(strings.Fields(s), " "))
	parts := typeForm.FindStringSubmatch(strings.TrimSuffix(s, " generated by default as identity"))
	if parts == nil || typeNames[parts[1]] == "" {
		return ""
	}
	name, args, array := typeNames[parts[1]], strings.ReplaceAll(parts[2], " ", ""), parts[3]
	switch {
	case strings.HasPrefix(name, "time"):
		args = ""
	case name == "numeric" && args != "" && !strings.Contains(args, ","):
		args = strings.TrimSuffix(args, ")") + ",0)"
	case name == "character" && args == "":
		args = "(1)"
	}
	return name + args + array
}

// AlterColumn makes a column what the model says: its type, whether it takes NULL, its default.
func (m Migrator) AlterColumn(value interface{}, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema == nil {
			return errors.New("failed to get schema")
		}
		field := stmt.Schema.LookUpField(name)
		if field == nil {
			return fmt.Errorf("failed to look up field with name: %s", name)
		}
		columns, err := m.ColumnTypes(value)
		if err != nil {
			return err
		}
		for _, column := range columns {
			if column.Name() != field.DBName {
				continue
			}
			have, _ := column.ColumnType()
			if want := canonicalType(m.DataTypeOf(field)); want == "" || want != have {
				if err := m.setType(stmt, field); err != nil {
					return err
				}
			}
			if nullable, ok := column.Nullable(); ok && nullable == field.NotNull && !field.PrimaryKey {
				if err := m.setNotNull(stmt, field); err != nil {
					return err
				}
			}
			return m.setDefault(stmt, field, column, true)
		}
		return fmt.Errorf("column %s does not exist", field.DBName)
	})
}

func (m Migrator) alter(stmt *gorm.Statement, field *schema.Field, change string) error {
	defer m.resetPreparedStmts()
	return m.DB.Exec("ALTER TABLE ? ALTER COLUMN ? ?",
		m.CurrentTable(stmt), clause.Column{Name: field.DBName}, clause.Expr{SQL: change, WithoutParentheses: true}).Error
}

func (m Migrator) setType(stmt *gorm.Statement, field *schema.Field) error {
	return m.alter(stmt, field, "TYPE "+strings.TrimSuffix(m.DataTypeOf(field), " GENERATED BY DEFAULT AS IDENTITY"))
}

func (m Migrator) setNotNull(stmt *gorm.Statement, field *schema.Field) error {
	if field.NotNull {
		return m.alter(stmt, field, "SET NOT NULL")
	}
	return m.alter(stmt, field, "DROP NOT NULL")
}

// setDefault gives the column the model's default, if it has another. A default the model does not
// have is dropped only when drop is set.
func (m Migrator) setDefault(stmt *gorm.Statement, field *schema.Field, column gorm.ColumnType, drop bool) error {
	if generated, _ := column.AutoIncrement(); generated || field.AutoIncrement {
		return nil // the default is the column's sequence
	}
	have, exists := column.DefaultValue()
	if field.DefaultValueInterface == nil && strings.EqualFold(field.DefaultValue, "NULL") {
		if exists {
			return m.alter(stmt, field, "DROP DEFAULT")
		}
		return nil
	}
	if !field.HasDefaultValue || field.DefaultValue == "(-)" || (field.DefaultValueInterface == nil && field.DefaultValue == "") {
		if exists && drop {
			return m.alter(stmt, field, "DROP DEFAULT")
		}
		return nil
	}
	if exists && sameDefault(have, field) {
		return nil
	}
	want := field.DefaultValue
	if field.DefaultValueInterface != nil {
		want = m.Dialector.Explain("$1", field.DefaultValueInterface)
	}
	return m.alter(stmt, field, "SET DEFAULT "+want)
}

func sameDefault(have string, field *schema.Field) bool {
	want := unquoteLiteral(field.DefaultValue)
	if field.DefaultValueInterface != nil {
		want = fmt.Sprint(field.DefaultValueInterface)
	}
	if have == want {
		return true
	}
	switch field.GORMDataType {
	case schema.String, schema.Bytes:
		return false
	case schema.Int, schema.Uint, schema.Float:
		a, errA := strconv.ParseFloat(have, 64)
		b, errB := strconv.ParseFloat(want, 64)
		return errA == nil && errB == nil && a == b
	default:
		return strings.EqualFold(have, want)
	}
}

// MigrateColumn brings an existing column up to the model in an AutoMigrate. It never narrows a
// column, or drops a default, that the model says nothing about.
func (m Migrator) MigrateColumn(value interface{}, field *schema.Field, column gorm.ColumnType) error {
	if field.IgnoreMigration {
		return nil
	}
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if !field.PrimaryKey {
			if have, ok := column.ColumnType(); ok && m.needsType(field, have) {
				if err := m.setType(stmt, field); err != nil {
					return err
				}
			}
			// As GORM documents, NOT NULL is only ever lifted: imposing it could fail on the rows.
			if nullable, ok := column.Nullable(); ok && !nullable && !field.NotNull {
				if err := m.setNotNull(stmt, field); err != nil {
					return err
				}
			}
			if err := m.setDefault(stmt, field, column, false); err != nil {
				return err
			}
		}
		if have, _ := column.Comment(); field.Comment != "" && field.Comment != have {
			return m.comment(stmt, field)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return m.DB.Migrator().MigrateColumnUnique(value, field, column)
}

// integerWidth ranks the integer types.
var integerWidth = map[string]int{"smallint": 1, "integer": 2, "bigint": 3}

// needsType tells whether AutoMigrate changes the type of a column that has the type have. A type
// named in the model's tag is applied, and so is one of another kind: text that became a number.
// Within a kind, the type GORM derives from the Go type only widens the column. A table made by hand,
// or by an earlier version of this dialector, may well hold an INT, a TEXT or a TIMESTAMP where a new
// one gets a BIGINT, a VARCHAR or a TIMESTAMPTZ, and converting it could fail, or lose or shift data.
func (m Migrator) needsType(field *schema.Field, have string) bool {
	want := canonicalType(m.DataTypeOf(field))
	if want == "" || want == have || canonicalType(have) == "" {
		return false
	}
	if field.TagSettings["TYPE"] != "" {
		return true
	}
	if want == "bytea" && have == "text" {
		return false // where an earlier version kept a []byte
	}
	if typeKind(want) != typeKind(have) {
		return true
	}
	if integerWidth[have] > 0 && integerWidth[want] > 0 {
		return integerWidth[want] > integerWidth[have]
	}
	var from, to int
	if _, err := fmt.Sscanf(have, "character varying(%d)", &from); err != nil {
		return false
	}
	if want == "text" {
		return true
	}
	_, err := fmt.Sscanf(want, "character varying(%d)", &to)
	return err == nil && to > from
}

// typeKind groups the types that hold the same sort of value.
func typeKind(canonical string) string {
	name, _, _ := strings.Cut(canonical, "(")
	switch {
	case strings.HasSuffix(name, "[]"):
		return "array"
	case name == "boolean", name == "bytea":
		return name
	case integerWidth[name] > 0, name == "numeric", name == "double precision", name == "real":
		return "number"
	case strings.HasPrefix(name, "time"), name == "date":
		return "time"
	default:
		return "text" // and what a string reads and writes: UUID, JSON, INTERVAL
	}
}

// MigrateColumnUnique adds the constraint of a `unique` tag, or drops the one a removed tag left. A
// constraint of another name is not GORM's to drop.
func (m Migrator) MigrateColumnUnique(value interface{}, field *schema.Field, column gorm.ColumnType) error {
	unique, ok := column.Unique()
	if !ok || field.PrimaryKey || unique == field.Unique {
		return nil
	}
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		name := m.DB.NamingStrategy.UniqueName(stmt.Table, field.DBName)
		if field.Unique {
			return m.DB.Migrator().CreateConstraint(value, name)
		}
		if m.hasConstraint(stmt, stmt.Table, name) {
			return m.DB.Migrator().DropConstraint(value, name)
		}
		return nil
	})
}

// GetTypeAliases returns the other names of a type.
func (m Migrator) GetTypeAliases(name string) (aliases []string) {
	canonical := typeNames[strings.ToLower(name)]
	for alias, of := range typeNames {
		if canonical != "" && of == canonical && alias != strings.ToLower(name) {
			aliases = append(aliases, alias)
		}
	}
	return
}

// --- constraints and indexes ---

func (m Migrator) hasConstraint(stmt *gorm.Statement, table, name string) bool {
	schemaName, table := m.locate(stmt, table)
	return m.count("SELECT count(*) FROM information_schema.table_constraints WHERE table_schema = ? AND table_name = ? AND constraint_name = ?", schemaName, table, name)
}

// HasConstraint reports whether a constraint, named by itself or by its model field, exists.
func (m Migrator) HasConstraint(value interface{}, name string) (found bool) {
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		constraint, table := m.GuessConstraintInterfaceAndTable(stmt, name)
		if constraint != nil {
			name = constraint.GetName()
		}
		found = m.hasConstraint(stmt, table, name)
		return nil
	})
	return
}

func indexName(stmt *gorm.Statement, name string) string {
	if stmt.Schema != nil {
		if index := stmt.Schema.LookIndex(name); index != nil {
			return index.Name
		}
	}
	return name
}

// HasIndex reports whether an index, named by itself or by its model field, exists.
func (m Migrator) HasIndex(value interface{}, name string) (found bool) {
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		schemaName, table := m.locate(stmt, stmt.Table)
		found = m.count("SELECT count(*) FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? AND index_name = ?", schemaName, table, indexName(stmt, name))
		return nil
	})
	return
}

// GetIndexes lists the indexes of the table backing value, those behind its constraints included.
func (m Migrator) GetIndexes(value interface{}) ([]gorm.Index, error) {
	var indexes []gorm.Index
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		schemaName, table := m.locate(stmt, stmt.Table)
		var primaryKey string
		if err := m.query("SELECT constraint_name FROM information_schema.table_constraints WHERE table_schema = ? AND table_name = ? AND constraint_type = ?", schemaName, table, "PRIMARY KEY").Scan(&primaryKey).Error; err != nil {
			return err
		}
		var columns []struct {
			IndexName  string
			ColumnName sql.NullString // NULL for an expression
			NonUnique  int
		}
		if err := m.query("SELECT index_name, column_name, non_unique FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? ORDER BY index_name, seq_in_index", schemaName, table).Scan(&columns).Error; err != nil {
			return err
		}
		var current *migrator.Index
		for _, c := range columns {
			if current == nil || current.NameValue != c.IndexName {
				current = &migrator.Index{
					TableName:       stmt.Table,
					NameValue:       c.IndexName,
					PrimaryKeyValue: sql.NullBool{Bool: c.IndexName == primaryKey, Valid: true},
					UniqueValue:     sql.NullBool{Bool: c.NonUnique == 0, Valid: true},
				}
				indexes = append(indexes, current)
			}
			if c.ColumnName.Valid {
				current.ColumnList = append(current.ColumnList, c.ColumnName.String)
			}
		}
		return nil
	})
	return indexes, err
}

// BuildIndexOptions writes the columns of an index. The server has no prefix length.
func (m Migrator) BuildIndexOptions(opts []schema.IndexOption, stmt *gorm.Statement) (results []interface{}) {
	for _, opt := range opts {
		column := stmt.Quote(opt.DBName)
		if opt.Expression != "" {
			column = opt.Expression
		}
		if opt.Collate != "" {
			column += " COLLATE " + opt.Collate
		}
		if opt.Sort != "" {
			column += " " + opt.Sort
		}
		results = append(results, clause.Expr{SQL: column})
	}
	return
}

// CreateIndex creates an index of a model.
func (m Migrator) CreateIndex(value interface{}, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema == nil {
			return errors.New("failed to get schema")
		}
		index := stmt.Schema.LookIndex(name)
		if index == nil {
			return fmt.Errorf("failed to create index with name %s", name)
		}
		query := "CREATE "
		if index.Class != "" {
			query += index.Class + " "
		}
		query += "INDEX ? ON ?"
		if index.Type != "" {
			query += " USING " + index.Type
		}
		query += " ?"
		if index.Option != "" {
			query += " " + index.Option
		}
		if index.Where != "" {
			query += " WHERE " + index.Where
		}
		return m.DB.Exec(query, clause.Column{Name: index.Name}, m.CurrentTable(stmt), m.BuildIndexOptions(index.Fields, stmt)).Error
	})
}

// DropIndex drops an index. The server has no ON clause in DROP INDEX.
func (m Migrator) DropIndex(value interface{}, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		return m.DB.Exec("DROP INDEX ?", clause.Column{Name: indexName(stmt, name)}).Error
	})
}

// RenameIndex always fails: the server cannot rename an index.
func (m Migrator) RenameIndex(interface{}, string, string) error {
	return errors.New("nusadb: the server cannot rename an index; drop it and create it under the new name")
}
