package server

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/engine"
)

func startServerCfg(t *testing.T, cfg Config) string {
	t.Helper()
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewWithConfig(db, cfg)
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

func startupPacket() []byte {
	body := binary.BigEndian.AppendUint32(nil, protocolV3)
	body = cstr(cstr(body, "user"), "test")
	body = append(body, 0)
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(body)+4)), body...)
}

func rawDial(t *testing.T, addr string) (net.Conn, *pgClient) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	return c, &pgClient{t: t, c: c, r: bufio.NewReader(c)}
}

func TestPasswordAuthentication(t *testing.T) {
	addr := startServerCfg(t, Config{Password: "s3cret"})
	for _, tc := range []struct {
		pw   string
		want string
	}{{"s3cret", "Z"}, {"wrong", "!28P01"}} {
		c, p := rawDial(t, addr)
		_, _ = c.Write(startupPacket())
		m := p.read()
		if m.typ != 'R' || binary.BigEndian.Uint32(m.body) != 3 {
			t.Fatalf("expected cleartext password request, got %q", m.typ)
		}
		p.send('p', cstr(nil, tc.pw))
		got := render(p.untilReadyOrError())
		if !strings.Contains(got, tc.want) {
			t.Errorf("password %q: got %s, want %s", tc.pw, got, tc.want)
		}
		_ = c.Close()
	}
}

// untilReadyOrError reads until ReadyForQuery or an ErrorResponse.
func (p *pgClient) untilReadyOrError() []pgMsg {
	var out []pgMsg
	for {
		m := p.read()
		out = append(out, m)
		if m.typ == 'Z' || m.typ == 'E' {
			return out
		}
	}
}

func TestConnectionLimit(t *testing.T) {
	addr := startServerCfg(t, Config{MaxConns: 2})
	a := dial(t, addr)
	b := dial(t, addr)
	c, p := rawDial(t, addr)
	defer func() { _ = c.Close() }()
	if got := render([]pgMsg{p.read()}); got != "!53300" {
		t.Fatalf("third connection: %s", got)
	}
	a.send('X', nil)
	b.send('X', nil)
}

func TestOversizedAndTruncatedMessages(t *testing.T) {
	addr := startServerCfg(t, Config{Password: "pw"})
	// A pre-auth message larger than 1 KiB is refused before reading it.
	c, p := rawDial(t, addr)
	_, _ = c.Write(startupPacket())
	p.read() // password request
	_, _ = c.Write([]byte{'p', 0, 0, 0x10, 0})
	if _, err := io.ReadAll(c); err != nil {
		t.Fatalf("expected the server to close the connection, got %v", err)
	}
	_ = c.Close()

	// A query header claiming 15 MiB with no body must not make the server
	// allocate 15 MiB per connection up front.
	addr2 := startServerCfg(t, Config{})
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var conns []net.Conn
	for i := 0; i < 20; i++ {
		c, p := rawDial(t, addr2)
		_, _ = c.Write(startupPacket())
		p.untilReady()
		_, _ = c.Write([]byte{'Q', 0, 0xF0, 0, 0, 's', 'e', 'l'})
		conns = append(conns, c)
	}
	time.Sleep(200 * time.Millisecond)
	runtime.ReadMemStats(&after)
	if grown := int64(after.HeapInuse) - int64(before.HeapInuse); grown > 64<<20 {
		t.Fatalf("heap grew by %d MiB for 20 stalled 15 MiB headers", grown>>20)
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

func TestIdleTimeout(t *testing.T) {
	addr := startServerCfg(t, Config{IdleTimeout: 150 * time.Millisecond})
	a := dial(t, addr)
	time.Sleep(400 * time.Millisecond)
	_ = a.c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := a.r.ReadByte(); err == nil {
		t.Fatal("idle connection was not closed")
	}
}

func TestStreamingLargeResult(t *testing.T) {
	addr := startServerCfg(t, Config{})
	a := dial(t, addr)
	a.query("create table big (id int primary key, v text)")
	var q strings.Builder
	q.WriteString("insert into big values ")
	for i := 0; i < 5000; i++ {
		if i > 0 {
			q.WriteString(",")
		}
		q.WriteString("(" + strconv.Itoa(i) + ", 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')")
	}
	a.query(q.String())
	a.send('Q', cstr(nil, "select * from big"))
	rows, desc := 0, ""
	for {
		m := a.read()
		switch m.typ {
		case 'T':
			desc = render([]pgMsg{m})
		case 'D':
			rows++
		}
		if m.typ == 'Z' {
			break
		}
	}
	if rows != 5000 || desc != "(id,v)" {
		t.Fatalf("streamed %d rows, desc %s", rows, desc)
	}
}
