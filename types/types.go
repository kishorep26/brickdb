// Package types defines SQL values, their comparison and arithmetic
// semantics, the on-disk row encoding, and an order-preserving key encoding
// used by indexes.
package types

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"

	"github.com/kishorep26/brickdb/dberr"
)

// Type is a SQL column type.
type Type uint8

// Supported types.
const (
	Null Type = iota
	Int
	Float
	Text
	Bool
)

func (t Type) String() string {
	switch t {
	case Null:
		return "NULL"
	case Int:
		return "INTEGER"
	case Float:
		return "FLOAT"
	case Text:
		return "TEXT"
	case Bool:
		return "BOOLEAN"
	}
	return fmt.Sprintf("Type(%d)", uint8(t))
}

// ParseType maps a SQL type name to a Type.
func ParseType(name string) (Type, bool) {
	switch strings.ToUpper(name) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "INT4", "INT8":
		return Int, true
	case "FLOAT", "REAL", "DOUBLE", "NUMERIC", "DECIMAL", "FLOAT8":
		return Float, true
	case "TEXT", "VARCHAR", "CHAR", "STRING":
		return Text, true
	case "BOOL", "BOOLEAN":
		return Bool, true
	}
	return Null, false
}

// Value is a SQL value. The zero Value is NULL.
type Value struct {
	T Type
	I int64
	F float64
	S string
	B bool
}

// NewInt returns an INTEGER value.
func NewInt(i int64) Value { return Value{T: Int, I: i} }

// NewFloat returns a FLOAT value.
func NewFloat(f float64) Value { return Value{T: Float, F: f} }

// NewText returns a TEXT value.
func NewText(s string) Value { return Value{T: Text, S: s} }

// NewBool returns a BOOLEAN value.
func NewBool(b bool) Value { return Value{T: Bool, B: b} }

// IsNull reports whether v is NULL.
func (v Value) IsNull() bool { return v.T == Null }

// String renders v the way the REPL and the wire protocol display it.
func (v Value) String() string {
	switch v.T {
	case Null:
		return "NULL"
	case Int:
		return strconv.FormatInt(v.I, 10)
	case Float:
		return strconv.FormatFloat(v.F, 'g', -1, 64)
	case Text:
		return v.S
	case Bool:
		if v.B {
			return "true"
		}
		return "false"
	}
	return "?"
}

// SQL renders v as a SQL literal.
func (v Value) SQL() string {
	switch v.T {
	case Text:
		return "'" + strings.ReplaceAll(v.S, "'", "''") + "'"
	case Bool:
		if v.B {
			return "TRUE"
		}
		return "FALSE"
	case Float:
		s := strconv.FormatFloat(v.F, 'g', -1, 64)
		if !strings.ContainsAny(s, ".eEIN") {
			s += ".0"
		}
		return s
	}
	return v.String()
}

// ErrTypeMismatch is returned when values of incompatible types meet.
var ErrTypeMismatch = errors.New("type mismatch")

// Compare orders two non-NULL values. Ints and floats compare numerically.
func Compare(a, b Value) (int, error) {
	if a.T == Int && b.T == Int {
		return cmp3(a.I < b.I, a.I > b.I), nil
	}
	if isNum(a) && isNum(b) {
		x, y := a.asFloat(), b.asFloat()
		return cmp3(x < y, x > y), nil
	}
	if a.T != b.T {
		return 0, dberr.New(dberr.DatatypeMismatch, "%w: cannot compare %v with %v", ErrTypeMismatch, a.T, b.T)
	}
	switch a.T {
	case Text:
		return strings.Compare(a.S, b.S), nil
	case Bool:
		return cmp3(!a.B && b.B, a.B && !b.B), nil
	}
	return 0, dberr.New(dberr.DatatypeMismatch, "%w: cannot compare %v", ErrTypeMismatch, a.T)
}

// CompareNullsFirst orders values with NULL before everything else; used by
// ORDER BY.
func CompareNullsFirst(a, b Value) int {
	switch {
	case a.IsNull() && b.IsNull():
		return 0
	case a.IsNull():
		return -1
	case b.IsNull():
		return 1
	}
	c, err := Compare(a, b)
	if err != nil {
		return cmp3(a.T < b.T, a.T > b.T)
	}
	return c
}

func cmp3(less, greater bool) int {
	switch {
	case less:
		return -1
	case greater:
		return 1
	}
	return 0
}

func isNum(v Value) bool { return v.T == Int || v.T == Float }

func (v Value) asFloat() float64 {
	if v.T == Int {
		return float64(v.I)
	}
	return v.F
}

// Arith applies + - * / % to two values (NULL in, NULL out).
func Arith(op string, a, b Value) (Value, error) {
	if a.IsNull() || b.IsNull() {
		return Value{}, nil
	}
	if op == "||" {
		return NewText(a.String() + b.String()), nil
	}
	if !isNum(a) || !isNum(b) {
		return Value{}, dberr.New(dberr.DatatypeMismatch, "%w: %v %s %v", ErrTypeMismatch, a.T, op, b.T)
	}
	if a.T == Int && b.T == Int {
		x, y := a.I, b.I
		switch op {
		case "+":
			r, err := AddInt(x, y)
			return NewInt(r), err
		case "-":
			r, err := SubInt(x, y)
			return NewInt(r), err
		case "*":
			r, err := MulInt(x, y)
			return NewInt(r), err
		case "/":
			if y == 0 {
				return Value{}, dberr.New(dberr.DivisionByZero, "division by zero")
			}
			if x == math.MinInt64 && y == -1 {
				return Value{}, ErrIntegerOutOfRange
			}
			return NewInt(x / y), nil
		case "%":
			if y == 0 {
				return Value{}, dberr.New(dberr.DivisionByZero, "division by zero")
			}
			return NewInt(x % y), nil
		}
	}
	x, y := a.asFloat(), b.asFloat()
	switch op {
	case "+":
		return NewFloat(x + y), nil
	case "-":
		return NewFloat(x - y), nil
	case "*":
		return NewFloat(x * y), nil
	case "/":
		if y == 0 {
			return Value{}, dberr.New(dberr.DivisionByZero, "division by zero")
		}
		return NewFloat(x / y), nil
	case "%":
		if y == 0 {
			return Value{}, dberr.New(dberr.DivisionByZero, "division by zero")
		}
		return NewFloat(math.Mod(x, y)), nil
	}
	return Value{}, fmt.Errorf("unknown operator %s", op)
}

// ErrIntegerOutOfRange is returned when integer arithmetic overflows int64;
// BrickDB reports it instead of silently wrapping (as PostgreSQL does).
var ErrIntegerOutOfRange = dberr.New(dberr.NumericOutOfRange, "integer out of range")

// AddInt returns x+y or ErrIntegerOutOfRange.
func AddInt(x, y int64) (int64, error) {
	s := x + y
	if (x^s)&(y^s) < 0 {
		return 0, ErrIntegerOutOfRange
	}
	return s, nil
}

// SubInt returns x-y or ErrIntegerOutOfRange.
func SubInt(x, y int64) (int64, error) {
	s := x - y
	if (x^y)&(x^s) < 0 {
		return 0, ErrIntegerOutOfRange
	}
	return s, nil
}

func absU(x int64) uint64 {
	if x < 0 {
		return uint64(-(x + 1)) + 1
	}
	return uint64(x)
}

// MulInt returns x*y or ErrIntegerOutOfRange.
func MulInt(x, y int64) (int64, error) {
	hi, lo := bits.Mul64(absU(x), absU(y))
	neg := (x < 0) != (y < 0)
	switch {
	case hi != 0:
		return 0, ErrIntegerOutOfRange
	case neg && lo <= 1<<63:
		return int64(-lo), nil // -lo wraps to MinInt64 exactly when lo == 1<<63
	case !neg && lo < 1<<63:
		return int64(lo), nil
	}
	return 0, ErrIntegerOutOfRange
}

// Coerce converts v to column type t for storage, allowing INT→FLOAT.
func Coerce(v Value, t Type) (Value, error) {
	if v.IsNull() || v.T == t {
		return v, nil
	}
	if t == Float && v.T == Int {
		return NewFloat(float64(v.I)), nil
	}
	if t == Int && v.T == Float && v.F == math.Trunc(v.F) && math.Abs(v.F) < 1<<62 {
		return NewInt(int64(v.F)), nil
	}
	return Value{}, dberr.New(dberr.DatatypeMismatch, "%w: cannot store %v value %s in %v column", ErrTypeMismatch, v.T, v.SQL(), t)
}

// Row encoding: u16 column count, then for each value a type tag byte and a
// payload (int/float: 8 bytes, bool: 1 byte, text: u32 length + bytes).

// EncodeRow serializes a row.
func EncodeRow(row []Value) []byte {
	buf := make([]byte, 2, 2+len(row)*9)
	binary.LittleEndian.PutUint16(buf, uint16(len(row)))
	for _, v := range row {
		buf = append(buf, byte(v.T))
		switch v.T {
		case Int:
			buf = binary.LittleEndian.AppendUint64(buf, uint64(v.I))
		case Float:
			buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(v.F))
		case Bool:
			if v.B {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case Text:
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(v.S)))
			buf = append(buf, v.S...)
		}
	}
	return buf
}

// ErrBadRow is returned for undecodable row bytes.
var ErrBadRow = errors.New("types: malformed row")

// DecodeRow parses a row produced by EncodeRow.
func DecodeRow(b []byte) ([]Value, error) {
	if len(b) < 2 {
		return nil, ErrBadRow
	}
	n := int(binary.LittleEndian.Uint16(b))
	b = b[2:]
	row := make([]Value, n)
	for i := range row {
		if len(b) < 1 {
			return nil, ErrBadRow
		}
		t := Type(b[0])
		b = b[1:]
		switch t {
		case Null:
		case Int, Float:
			if len(b) < 8 {
				return nil, ErrBadRow
			}
			u := binary.LittleEndian.Uint64(b)
			b = b[8:]
			if t == Int {
				row[i] = NewInt(int64(u))
			} else {
				row[i] = NewFloat(math.Float64frombits(u))
			}
		case Bool:
			if len(b) < 1 {
				return nil, ErrBadRow
			}
			row[i] = NewBool(b[0] == 1)
			b = b[1:]
		case Text:
			if len(b) < 4 {
				return nil, ErrBadRow
			}
			l := int(binary.LittleEndian.Uint32(b))
			b = b[4:]
			if len(b) < l {
				return nil, ErrBadRow
			}
			row[i] = NewText(string(b[:l]))
			b = b[l:]
		default:
			return nil, ErrBadRow
		}
	}
	return row, nil
}

// EncodeKey produces a byte string whose bytes.Compare order matches the SQL
// order of values of the same type, with NULL sorting first. The encoding is
// prefix-free, so a key can be followed by a RID suffix.
//
//	NULL:  0x00
//	INT:   0x01 + big-endian int64 with the sign bit flipped
//	FLOAT: 0x01 + IEEE bits, sign bit flipped (or all bits if negative)
//	BOOL:  0x01 + 0/1
//	TEXT:  0x01 + bytes with 0x00 escaped as 0x00 0xFF, terminated by 0x00 0x01
func EncodeKey(v Value) []byte {
	if v.IsNull() {
		return []byte{0x00}
	}
	buf := []byte{0x01}
	switch v.T {
	case Int:
		buf = binary.BigEndian.AppendUint64(buf, uint64(v.I)^(1<<63))
	case Float:
		u := math.Float64bits(v.F)
		if v.F == 0 {
			u = 0 // treat -0 as +0
		}
		if u&(1<<63) != 0 {
			u = ^u
		} else {
			u |= 1 << 63
		}
		buf = binary.BigEndian.AppendUint64(buf, u)
	case Bool:
		if v.B {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	case Text:
		for i := 0; i < len(v.S); i++ {
			c := v.S[i]
			if c == 0 {
				buf = append(buf, 0x00, 0xFF)
			} else {
				buf = append(buf, c)
			}
		}
		buf = append(buf, 0x00, 0x01)
	}
	return buf
}
