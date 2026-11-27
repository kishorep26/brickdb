package server

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/engine"
)

// pgClient is a minimal PostgreSQL protocol client for tests.
type pgClient struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

type pgMsg struct {
	typ  byte
	body []byte
}

func dial(t *testing.T, addr string) *pgClient {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	p := &pgClient{t: t, c: c, r: bufio.NewReader(c)}
	// SSLRequest must be declined with 'N'.
	ssl := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 8), sslRequest)
	if _, err := c.Write(ssl); err != nil {
		t.Fatal(err)
	}
	if b, err := p.r.ReadByte(); err != nil || b != 'N' {
		t.Fatalf("ssl response %q %v", b, err)
	}
	body := binary.BigEndian.AppendUint32(nil, protocolV3)
	body = cstr(cstr(body, "user"), "test")
	body = append(body, 0)
	if _, err := c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body)+4)), body...)); err != nil {
		t.Fatal(err)
	}
	msgs := p.untilReady()
	if msgs[0].typ != 'R' || binary.BigEndian.Uint32(msgs[0].body) != 0 {
		t.Fatal("expected AuthenticationOk")
	}
	return p
}

func (p *pgClient) send(typ byte, body []byte) {
	b := append([]byte{typ}, binary.BigEndian.AppendUint32(nil, uint32(len(body)+4))...)
	if _, err := p.c.Write(append(b, body...)); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pgClient) read() pgMsg {
	typ, err := p.r.ReadByte()
	if err != nil {
		p.t.Fatal(err)
	}
	var lb [4]byte
	if _, err := io.ReadFull(p.r, lb[:]); err != nil {
		p.t.Fatal(err)
	}
	body := make([]byte, binary.BigEndian.Uint32(lb[:])-4)
	if _, err := io.ReadFull(p.r, body); err != nil {
		p.t.Fatal(err)
	}
	return pgMsg{typ, body}
}

func (p *pgClient) untilReady() []pgMsg {
	var out []pgMsg
	for {
		m := p.read()
		out = append(out, m)
		if m.typ == 'Z' {
			return out
		}
	}
}

// query runs a simple query and renders the response compactly:
// rows as "a,b", command tags as "[TAG]", errors as "!CODE", ready as "Z<status>".
func (p *pgClient) query(q string) string {
	p.send('Q', cstr(nil, q))
	return render(p.untilReady())
}

func render(msgs []pgMsg) string {
	var parts []string
	for _, m := range msgs {
		switch m.typ {
		case 'T':
			n := int(binary.BigEndian.Uint16(m.body))
			b := m.body[2:]
			var names []string
			for i := 0; i < n; i++ {
				end := strings.IndexByte(string(b), 0)
				names = append(names, string(b[:end]))
				b = b[end+1+18:]
			}
			parts = append(parts, "("+strings.Join(names, ",")+")")
		case 'D':
			n := int(binary.BigEndian.Uint16(m.body))
			b := m.body[2:]
			var cells []string
			for i := 0; i < n; i++ {
				l := int32(binary.BigEndian.Uint32(b))
				b = b[4:]
				if l < 0 {
					cells = append(cells, "NULL")
					continue
				}
				cells = append(cells, string(b[:l]))
				b = b[l:]
			}
			parts = append(parts, strings.Join(cells, ","))
		case 'C':
			parts = append(parts, "["+strings.TrimRight(string(m.body), "\x00")+"]")
		case 'E':
			code := ""
			for _, f := range strings.Split(string(m.body), "\x00") {
				if strings.HasPrefix(f, "C") {
					code = f[1:]
				}
			}
			parts = append(parts, "!"+code)
		case 'I':
			parts = append(parts, "empty")
		case 'Z':
			parts = append(parts, "Z"+string(m.body))
		}
	}
	return strings.Join(parts, " ")
}

func startServer(t *testing.T) string {
	t.Helper()
	db, err := engine.Open(":memory:", &engine.Options{LockTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(db)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
		_ = db.Close()
	})
	return ln.Addr().String()
}

func TestWireProtocol(t *testing.T) {
	addr := startServer(t)
	a := dial(t, addr)
	tests := []struct{ q, want string }{
		{"create table t (id int primary key, name text, ok bool, x float)", "[CREATE TABLE] ZI"},
		{"insert into t values (1, 'a', true, 1.5), (2, null, false, null)", "[INSERT 0 2] ZI"},
		{"select * from t order by id", "(id,name,ok,x) 1,a,t,1.5 2,NULL,f,NULL [SELECT 2] ZI"},
		{"select count(*) from t; select 1 as one", "(count) 2 [SELECT 1] (one) 1 [SELECT 1] ZI"},
		{"", "empty ZI"},
		{"selec", "!42601 ZI"},
		{"select * from nope", "!42P01 ZI"},
		{"insert into t values (1, 'dup', true, 0)", "!23505 ZI"},
		{"begin", "[BEGIN] ZT"},
		{"insert into t values (3, 'c', true, 0)", "[INSERT 0 1] ZT"},
		{"rollback", "[ROLLBACK] ZI"},
		{"select count(*) from t", "(count) 2 [SELECT 1] ZI"},
		{"explain select * from t where id = 1", "(QUERY PLAN) Project t.id, t.name, t.ok, t.x -> IndexScan t USING t_pkey (id = 1) [EXPLAIN] ZI"},
	}
	for _, tc := range tests {
		if got := a.query(tc.q); got != tc.want {
			t.Errorf("%q:\n got: %s\nwant: %s", tc.q, got, tc.want)
		}
	}
	// Extended protocol: error once, then ReadyForQuery at Sync.
	a.send('P', cstr(cstr(nil, ""), "select 1"))
	a.send('B', []byte{0, 0, 0, 0, 0, 0, 0})
	a.send('S', nil)
	if got := render(a.untilReady()); got != "!0A000 ZI" {
		t.Errorf("extended protocol: %s", got)
	}

	// A second client sees committed data and is blocked from writing while
	// the first holds an explicit write transaction.
	b := dial(t, addr)
	if got := a.query("begin; update t set name = 'z' where id = 1"); got != "[BEGIN] [UPDATE 1] ZT" {
		t.Fatalf("got %s", got)
	}
	if got := b.query("select name from t where id = 1"); got != "!55P03 ZI" {
		t.Fatalf("reader should time out behind the writer, got %s", got)
	}
	a.query("commit")
	if got := b.query("select name from t where id = 1"); got != "(name) z [SELECT 1] ZI" {
		t.Fatalf("got %s", got)
	}
	a.send('X', nil)
	b.send('X', nil)
}
