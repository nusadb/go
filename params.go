package nusadb

// Encoding statement arguments. Every value is sent as text together with the type it is meant as
// (docs/wire-protocol.md §10.4): without one the server guesses from the text, and reads the string
// "007" as the number 7.

import (
	"database/sql/driver"
	"fmt"
	"strconv"
	"time"
)

// params are encoded arguments. present[i] == false is NULL, and tags[i] the type declared for it.
type params struct {
	values  [][]byte
	present []bool
	tags    []byte
}

func namedToValues(named []driver.NamedValue) []driver.Value {
	values := make([]driver.Value, len(named))
	for i, n := range named {
		values[i] = n.Value
	}
	return values
}

// dependOnTypes reports whether an argument has to be written differently for different column
// types, so that the statement must be described before the arguments can be sent.
func dependOnTypes(args []driver.Value) bool {
	for _, a := range args {
		switch v := a.(type) {
		case time.Time, []byte:
			return true
		case string:
			if looksLikeBigInt(v) {
				return true
			}
		}
	}
	return false
}

// encodeArgs renders driver values as wire text fields. types are the parameter types the server
// reported; one it did not report is tagUnknown.
func encodeArgs(args []driver.Value, types []byte) params {
	p := params{
		values:  make([][]byte, len(args)),
		present: make([]bool, len(args)),
		tags:    make([]byte, len(args)),
	}
	for i, a := range args {
		if a == nil {
			continue
		}
		typ := byte(tagUnknown)
		if i < len(types) {
			typ = types[i]
		}
		p.present[i] = true
		var text string
		switch v := a.(type) {
		case string:
			text, p.tags[i] = v, tagText
			if typ == tagInt && looksLikeBigInt(v) {
				// The server reads text bound to a BIGINT column as an INTEGER, which this does not
				// fit; declared as the number it is, it does.
				p.tags[i] = tagInt
			}
		case []byte:
			if v == nil && typ == tagJSON {
				p.present[i] = false // no JSON text is empty
				continue
			}
			text, p.tags[i] = encodeBytes(v, typ)
		case bool:
			text, p.tags[i] = strconv.FormatBool(v), tagBool
		case int64:
			text, p.tags[i] = strconv.FormatInt(v, 10), tagInt
		case float64:
			text, p.tags[i] = strconv.FormatFloat(v, 'g', -1, 64), tagFloat
		case time.Time:
			text, p.tags[i] = encodeTime(v, typ)
		default:
			text = fmt.Sprintf("%v", v)
		}
		p.values[i] = []byte(text)
	}
	return p
}

// encodeBytes writes a []byte as its parameter's type reads it. A []byte is binary data for a BYTEA,
// but just as often text in its raw form: a json.RawMessage, or the output of a Marshal.
func encodeBytes(v []byte, typ byte) (string, byte) {
	switch typ {
	case tagUnknown, tagBytes:
		return string(byteaHexLiteral(v)), tagBytes
	case tagJSON:
		return string(v), tagJSON
	default:
		return string(v), tagText
	}
}

// encodeTime writes a time as its parameter's type reads it. A TIMESTAMPTZ gets the instant. The
// types without a zone get the date and clock time as they read in the value's own location.
func encodeTime(v time.Time, typ byte) (string, byte) {
	switch typ {
	case tagDate:
		return v.Format("2006-01-02"), tagDate
	case tagTime:
		return v.Format("15:04:05.999999"), tagTime
	case tagTimeTZ:
		return v.Format("15:04:05.999999-07:00"), tagTimeTZ
	case tagTimestamp, tagText:
		return v.Format("2006-01-02 15:04:05.999999"), typ
	default:
		return v.UTC().Format("2006-01-02 15:04:05.999999-07:00"), tagTimestampTZ
	}
}
