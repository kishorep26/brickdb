package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/kishorep26/brickdb/engine"
)

func TestComplete(t *testing.T) {
	tests := []struct {
		in   string
		want bool
	}{
		{"select 1;", true},
		{"select 1", false},
		{"select ';'", false},
		{"select ';';", true},
		{"select 'unterminated;", false},
		{"select 1; -- trailing comment", true},
		{"/* ; */ select 1", false},
	}
	for _, tc := range tests {
		if got := complete(tc.in); got != tc.want {
			t.Errorf("complete(%q) = %v", tc.in, got)
		}
	}
}

func TestShellScript(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var out bytes.Buffer
	sh := &shell{db: db, s: db.NewSession(), out: &out}
	script := "create table t (id int primary key,\n name text);\ninsert into t values (1, 'a'), (22, NULL);\n\\d t\nselect * from t order by id;\nselect nope;\n"
	ok := sh.loop(strings.NewReader(script), false)
	if ok {
		t.Fatal("expected failure status after an error")
	}
	got := out.String()
	for _, want := range []string{
		"CREATE TABLE", "INSERT 0 2", "t_pkey PRIMARY KEY, btree (id)",
		" id | name\n----+------\n  1 | a\n 22 |\n(2 rows)\n",
		`ERROR: column "nope" does not exist`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output missing %q:\n%s", want, got)
		}
	}
}
