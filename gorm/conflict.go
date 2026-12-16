package nusadbgorm

import (
	"database/sql/driver"
	"encoding/hex"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// buildOnConflict writes ON CONFLICT with its values as literals. The server does not bind the
// parameters of this clause: `DO UPDATE SET n = $3` fails with 42P02.
func buildOnConflict(c clause.Clause, builder clause.Builder) {
	onConflict, ok := c.Expression.(clause.OnConflict)
	if !ok {
		return
	}
	if stmt, ok := builder.(*gorm.Statement); ok {
		builder = literalBuilder{stmt}
	}
	builder.WriteString("ON CONFLICT ")
	onConflict.Build(builder)
}

// literalBuilder builds into a statement, writing each value into the SQL text instead of binding it.
type literalBuilder struct {
	*gorm.Statement
}

// AddVar writes values the way gorm.Statement.AddVar binds them: a list is expanded, and whatever
// is SQL already is written as it is.
func (b literalBuilder) AddVar(writer clause.Writer, vars ...interface{}) {
	for i, v := range vars {
		if i > 0 {
			writer.WriteByte(',')
		}
		switch v := v.(type) {
		case clause.Column, clause.Table:
			b.QuoteTo(writer, v)
		case gorm.Valuer:
			expr := v.GormValue(b.Context, b.DB)
			expr.Build(b)
		case clause.Expression:
			v.Build(b)
		case *gorm.DB:
			// A subquery: GORM can only bind its values.
			b.Statement.AddVar(writer, v)
		case driver.Valuer, []byte, time.Time:
			b.writeValue(writer, v)
		default:
			rv := reflect.ValueOf(v)
			if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
				b.writeValue(writer, v)
				continue
			}
			writer.WriteByte('(')
			if rv.Len() == 0 {
				writer.WriteString("NULL")
			}
			for i := 0; i < rv.Len(); i++ {
				if i > 0 {
					writer.WriteByte(',')
				}
				b.AddVar(writer, rv.Index(i).Interface())
			}
			writer.WriteByte(')')
		}
	}
}

func (b literalBuilder) writeValue(writer clause.Writer, v interface{}) {
	value, err := driver.DefaultParameterConverter.ConvertValue(v)
	if err != nil {
		_ = b.AddError(err)
		return
	}
	writer.WriteString(literal(value))
}

// literal writes a driver value as SQL. A backslash has no meaning in a string literal, so doubling
// the quotes is all the escaping there is.
func literal(value driver.Value) string {
	switch v := value.(type) {
	case nil:
		return "NULL"
	case bool:
		return strconv.FormatBool(v)
	case int64:
		if v < 0 {
			return "(" + strconv.FormatInt(v, 10) + ")" // after a minus sign, "--" would be a comment
		}
		return strconv.FormatInt(v, 10)
	case float64:
		text := strconv.FormatFloat(v, 'g', -1, 64)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "'" + text + "'::FLOAT"
		}
		if v < 0 {
			return "(" + text + ")"
		}
		return text
	case []byte:
		return `'\x` + hex.EncodeToString(v) + "'::BYTEA"
	case time.Time:
		return "'" + v.UTC().Format("2006-01-02 15:04:05.999999-07:00") + "'::TIMESTAMPTZ"
	case string:
		return "'" + strings.ReplaceAll(v, "'", "''") + "'"
	default:
		return "NULL" // not a driver.Value
	}
}
