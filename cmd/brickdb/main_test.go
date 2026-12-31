package main

import (
	"bytes"
	"io"
	"log"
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

func TestParsePeers(t *testing.T) {
	got, err := parsePeers(" 1=127.0.0.1:7001, 2=db-2.internal:7001 ,3=[::1]:7003,")
	if err != nil || len(got) != 3 || got[1] != "127.0.0.1:7001" || got[2] != "db-2.internal:7001" || got[3] != "[::1]:7003" {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := parsePeers(""); err != nil || len(got) != 0 {
		t.Fatalf("empty: %v, %v", got, err)
	}
	for _, bad := range []string{"1", "0=h:1", "x=h:1", "1=nohostport", "1=h:1,1=h:2", "-1=h:1"} {
		if _, err := parsePeers(bad); err == nil {
			t.Errorf("parsePeers(%q) succeeded", bad)
		}
	}
}

func TestJoinClusterRefusesUnsafeSetups(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	logger := log.New(io.Discard, "", 0)
	for name, tc := range map[string]struct {
		path string
		f    clusterFlags
		want string
	}{
		"in-memory database": {":memory:", clusterFlags{id: 1, peers: "1=127.0.0.1:1"}, "needs a database file"},
		"self not in peers":  {"x.db", clusterFlags{id: 4, peers: "1=127.0.0.1:1,2=127.0.0.1:2"}, "including this node"},
		"bad peers":          {"x.db", clusterFlags{id: 1, peers: "1=oops"}, "-peers"},
		"bad sql peers":      {"x.db", clusterFlags{id: 1, peers: "1=127.0.0.1:1", sqlPeers: "nope"}, "-sql-peers"},
		"public address":     {"x.db", clusterFlags{id: 1, peers: "1=10.1.2.3:7001"}, "neither authenticated nor encrypted"},
	} {
		if _, err := joinCluster(db, tc.path, tc.f, logger); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want an error containing %q", name, err, tc.want)
		}
	}
}
