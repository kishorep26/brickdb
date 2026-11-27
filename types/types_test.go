package types

import (
	"bytes"
	"math"
	"math/rand"
	"sort"
	"testing"
)

func TestRowRoundTrip(t *testing.T) {
	rows := [][]Value{
		{},
		{NewInt(-5), NewFloat(3.25), NewText("héllo"), NewBool(true), {}},
		{NewText(""), NewInt(math.MaxInt64), NewInt(math.MinInt64)},
	}
	for _, r := range rows {
		got, err := DecodeRow(EncodeRow(r))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(r) {
			t.Fatalf("len %d want %d", len(got), len(r))
		}
		for i := range r {
			if got[i] != r[i] {
				t.Fatalf("value %d: %+v want %+v", i, got[i], r[i])
			}
		}
	}
	for _, bad := range [][]byte{{}, {1}, {1, 0, 9}, {1, 0, 3, 5, 0, 0, 0}} {
		if _, err := DecodeRow(bad); err == nil {
			t.Fatalf("decoded garbage %v", bad)
		}
	}
}

func TestKeyOrderMatchesValueOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	gens := map[string]func() Value{
		"int": func() Value { return NewInt(rng.Int63() - rng.Int63()) },
		"float": func() Value {
			return NewFloat((rng.Float64() - 0.5) * math.Pow(10, float64(rng.Intn(20)-10)))
		},
		"text": func() Value {
			b := make([]byte, rng.Intn(6))
			for i := range b {
				b[i] = byte(rng.Intn(4)) // includes 0x00 bytes
			}
			return NewText(string(b))
		},
		"bool": func() Value { return NewBool(rng.Intn(2) == 0) },
	}
	for name, gen := range gens {
		t.Run(name, func(t *testing.T) {
			vals := []Value{{}}
			for i := 0; i < 500; i++ {
				vals = append(vals, gen())
			}
			sort.Slice(vals, func(i, j int) bool { return CompareNullsFirst(vals[i], vals[j]) < 0 })
			for i := 1; i < len(vals); i++ {
				a, b := EncodeKey(vals[i-1]), EncodeKey(vals[i])
				c := bytes.Compare(a, b)
				want := CompareNullsFirst(vals[i-1], vals[i])
				if (c < 0) != (want < 0) || (c == 0) != (want == 0) {
					t.Fatalf("order mismatch %v vs %v", vals[i-1], vals[i])
				}
			}
		})
	}
}

func TestArithAndCoerce(t *testing.T) {
	tests := []struct {
		op   string
		a, b Value
		want Value
		err  bool
	}{
		{"+", NewInt(2), NewInt(3), NewInt(5), false},
		{"/", NewInt(7), NewInt(2), NewInt(3), false},
		{"/", NewFloat(7), NewInt(2), NewFloat(3.5), false},
		{"%", NewInt(7), NewInt(0), Value{}, true},
		{"*", NewInt(2), Value{}, Value{}, false},
		{"+", NewText("a"), NewInt(1), Value{}, true},
		{"||", NewText("a"), NewInt(1), NewText("a1"), false},
	}
	for _, tc := range tests {
		got, err := Arith(tc.op, tc.a, tc.b)
		if (err != nil) != tc.err || (!tc.err && got != tc.want) {
			t.Errorf("%v %s %v = %v, %v", tc.a, tc.op, tc.b, got, err)
		}
	}
	if v, err := Coerce(NewInt(3), Float); err != nil || v != NewFloat(3) {
		t.Fatal("int→float")
	}
	if _, err := Coerce(NewText("x"), Int); err == nil {
		t.Fatal("text→int should fail")
	}
}
