// Package server exposes a BrickDB database over a subset of the PostgreSQL
// v3 wire protocol, enough for psql and other clients that use the simple
// query protocol.
//
// Supported: SSL negotiation (declined), startup with optional cleartext
// password authentication, simple queries ('Q') with multiple statements,
// RowDescription/DataRow in text format (rows are streamed, not buffered),
// CommandComplete, ErrorResponse with SQLSTATE codes, EmptyQueryResponse,
// ReadyForQuery with transaction status, and Terminate. Extended-protocol
// messages (Parse/Bind/Execute/...) are answered with an error, followed by
// ReadyForQuery at the next Sync.
//
// Abuse limits: a connection cap, a deadline for startup and
// authentication, small size caps on messages before authentication,
// message bodies read incrementally (a length header alone never causes a
// large allocation), an idle timeout and write deadlines.
package server

import (
	"bufio"
	"bytes"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/txn"
	"github.com/kishorep26/brickdb/types"
)

const (
	protocolV3 = 196608
	sslRequest = 80877103
	gssRequest = 80877104
	cancelReq  = 80877102

	maxStartupLength = 8 << 10  // startup packet
	maxPreAuthLength = 1 << 10  // password message
	maxMsgLength     = 16 << 20 // queries after authentication

	oidBool   = 16
	oidInt8   = 20
	oidText   = 25
	oidFloat8 = 701
)

// Config holds server limits. Zero values select the defaults.
type Config struct {
	// Password, if non-empty, is required from every client (cleartext
	// password authentication: use it only on trusted networks -- there is
	// no TLS).
	Password string
	// MaxConns caps concurrent connections (default 64).
	MaxConns int
	// StartupTimeout bounds startup and authentication (default 10s).
	StartupTimeout time.Duration
	// IdleTimeout closes connections idle between queries (default 10m;
	// negative disables).
	IdleTimeout time.Duration
	// WriteTimeout bounds each write to a client (default 30s).
	WriteTimeout time.Duration
}

func (c *Config) defaults() {
	if c.MaxConns <= 0 {
		c.MaxConns = 64
	}
	if c.StartupTimeout <= 0 {
		c.StartupTimeout = 10 * time.Second
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = 10 * time.Minute
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 30 * time.Second
	}
}

// Session is one client's session as the server uses it. *engine.Session
// implements it, and so does a session of a replicated node.
type Session interface {
	// ExecStream executes one statement, streaming SELECT rows to sink.
	ExecStream(st sql.Statement, sink engine.RowSink) (*engine.Result, error)
	// InTransaction reports whether an explicit transaction is open.
	InTransaction() bool
	// Close rolls back any open transaction.
	Close() error
}

// Server accepts PostgreSQL-protocol connections.
type Server struct {
	newSession func() Session
	cfg        Config
	Logger     *log.Logger

	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]bool
	closed bool
	wg     sync.WaitGroup
	nextID uint32
}

// New returns a server for db with default limits and no password.
func New(db *engine.DB) *Server { return NewWithConfig(db, Config{}) }

// NewWithConfig returns a server for db.
func NewWithConfig(db *engine.DB, cfg Config) *Server {
	return NewWithSessions(func() Session { return db.NewSession() }, cfg)
}

// NewWithSessions returns a server whose connections each get a session from
// newSession. It is how a replicated node is served: its sessions route
// statements through the cluster instead of straight to the local engine.
func NewWithSessions(newSession func() Session, cfg Config) *Server {
	cfg.defaults()
	return &Server{newSession: newSession, cfg: cfg, conns: map[net.Conn]bool{}, Logger: log.New(io.Discard, "", 0)}
}

// Serve accepts connections on ln until Close is called.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	for {
		c, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = c.Close()
			return nil
		}
		if len(s.conns) >= s.cfg.MaxConns {
			s.mu.Unlock()
			s.reject(c)
			continue
		}
		s.conns[c] = true
		s.nextID++
		id := s.nextID
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			s.handle(c, id)
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
		}()
	}
}

// reject refuses a connection over the limit without starting a session.
func (s *Server) reject(c net.Conn) {
	go func() {
		defer func() { _ = c.Close() }()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		w := bufio.NewWriter(c)
		cc := &conn{c: c, w: w}
		cc.errorMsg("53300", "sorry, too many clients already")
		_ = w.Flush()
	}()
	s.Logger.Printf("rejected connection from %s: connection limit %d reached", c.RemoteAddr(), s.cfg.MaxConns)
}

// Close stops accepting, closes every connection (rolling back their open
// transactions) and waits for handlers to exit.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	var err error
	if s.ln != nil {
		err = s.ln.Close()
	}
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return err
}

type conn struct {
	c   net.Conn
	r   *bufio.Reader
	w   *bufio.Writer
	ss  Session
	cfg Config
}

func (s *Server) handle(nc net.Conn, id uint32) {
	defer func() { _ = nc.Close() }()
	c := &conn{c: nc, r: bufio.NewReader(nc), w: bufio.NewWriter(nc), cfg: s.cfg}
	_ = nc.SetDeadline(time.Now().Add(s.cfg.StartupTimeout))
	if err := c.startup(id); err != nil {
		s.Logger.Printf("conn %d (%s): startup: %v", id, nc.RemoteAddr(), err)
		return
	}
	_ = nc.SetDeadline(time.Time{})
	c.ss = s.newSession()
	defer func() { _ = c.ss.Close() }()
	s.Logger.Printf("conn %d (%s): ready", id, nc.RemoteAddr())
	inError := false // extended protocol: skip until Sync after an error
	for {
		if s.cfg.IdleTimeout > 0 {
			_ = nc.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		}
		typ, body, err := c.readMsg(maxMsgLength)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				s.Logger.Printf("conn %d: %v", id, err)
			}
			return
		}
		_ = nc.SetReadDeadline(time.Time{})
		switch typ {
		case 'Q':
			c.simpleQuery(strings.TrimRight(string(body), "\x00"))
		case 'X':
			return
		case 'S':
			inError = false
			c.ready()
		case 'H':
			// Flush: everything is flushed after each message anyway
		case 'P', 'B', 'D', 'E', 'C', 'F':
			if !inError {
				c.errorMsg(dberr.FeatureNotSupported, "extended query protocol is not supported by BrickDB; use simple queries")
				inError = true
			}
		default:
			c.errorMsg("08P01", fmt.Sprintf("unsupported message type %q", typ))
			c.ready()
		}
		if err := c.flush(); err != nil {
			return
		}
	}
}

func (c *conn) flush() error {
	_ = c.c.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
	return c.w.Flush()
}

// readBody reads n bytes, growing the buffer only as data actually arrives,
// so a large length header from a slow or malicious client costs nothing.
func (c *conn) readBody(n int) ([]byte, error) {
	var buf bytes.Buffer
	if n <= 4096 {
		buf.Grow(n)
	}
	got, err := io.CopyN(&buf, c.r, int64(n))
	if err != nil || got != int64(n) {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf.Bytes(), nil
}

func (c *conn) readStartup() (uint32, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, err
	}
	n := binary.BigEndian.Uint32(hdr[:4])
	if n < 8 || n > maxStartupLength {
		return 0, fmt.Errorf("bad startup length %d", n)
	}
	if _, err := c.readBody(int(n - 8)); err != nil { // parameters are ignored
		return 0, err
	}
	return binary.BigEndian.Uint32(hdr[4:]), nil
}

func (c *conn) startup(id uint32) error {
	for {
		code, err := c.readStartup()
		if err != nil {
			return err
		}
		switch code {
		case sslRequest, gssRequest:
			if _, err := c.c.Write([]byte{'N'}); err != nil {
				return err
			}
			continue
		case cancelReq:
			return errors.New("cancel requests are not supported")
		case protocolV3:
		default:
			c.errorMsg("08P01", fmt.Sprintf("unsupported protocol version %d", code))
			_ = c.w.Flush()
			return fmt.Errorf("unsupported protocol %d", code)
		}
		break
	}
	if c.cfg.Password != "" {
		c.msg('R', binary.BigEndian.AppendUint32(nil, 3)) // AuthenticationCleartextPassword
		if err := c.w.Flush(); err != nil {
			return err
		}
		typ, body, err := c.readMsg(maxPreAuthLength)
		if err != nil {
			return err
		}
		pw := strings.TrimRight(string(body), "\x00")
		if typ != 'p' || subtle.ConstantTimeCompare([]byte(pw), []byte(c.cfg.Password)) != 1 {
			c.errorMsg("28P01", "password authentication failed")
			_ = c.w.Flush()
			return errors.New("password authentication failed")
		}
	}
	// AuthenticationOk
	c.msg('R', binary.BigEndian.AppendUint32(nil, 0))
	for _, kv := range [][2]string{
		{"server_version", "14.0 (BrickDB)"}, {"server_encoding", "UTF8"}, {"client_encoding", "UTF8"},
		{"DateStyle", "ISO, MDY"}, {"integer_datetimes", "on"}, {"standard_conforming_strings", "on"},
		{"TimeZone", "UTC"},
	} {
		c.msg('S', cstr(cstr(nil, kv[0]), kv[1]))
	}
	key := binary.BigEndian.AppendUint32(nil, id)
	c.msg('K', binary.BigEndian.AppendUint32(key, 0))
	c.ready()
	return c.w.Flush()
}

func (c *conn) readMsg(limit int) (byte, []byte, error) {
	typ, err := c.r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lb [4]byte
	if _, err := io.ReadFull(c.r, lb[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(lb[:])
	if n < 4 || n-4 > uint32(limit) {
		return 0, nil, fmt.Errorf("message length %d exceeds limit %d", n, limit)
	}
	body, err := c.readBody(int(n - 4))
	return typ, body, err
}

func cstr(b []byte, s string) []byte { return append(append(b, s...), 0) }

func (c *conn) msg(typ byte, body []byte) {
	_ = c.w.WriteByte(typ)
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(len(body)+4))
	_, _ = c.w.Write(lb[:])
	_, _ = c.w.Write(body)
}

func (c *conn) ready() {
	status := byte('I')
	if c.ss != nil && c.ss.InTransaction() {
		status = 'T'
	}
	c.msg('Z', []byte{status})
}

func (c *conn) errorMsg(code, text string) {
	b := cstr([]byte{'S'}, "ERROR")
	b = append(b, 'V')
	b = cstr(b, "ERROR")
	b = append(b, 'C')
	b = cstr(b, code)
	b = append(b, 'M')
	b = cstr(b, text)
	c.msg('E', append(b, 0))
}

// SQLState maps an engine error to a PostgreSQL error code using typed
// errors (never message text).
func SQLState(err error) string {
	if code := dberr.Code(err); code != "" {
		return code
	}
	switch {
	case errors.Is(err, txn.ErrDeadlock), errors.Is(err, engine.ErrDeadlockAborted):
		return "40P01"
	case errors.Is(err, txn.ErrLockTimeout):
		return "55P03"
	case errors.Is(err, txn.ErrFailed):
		return "58030" // io_error: the database has stopped
	case errors.Is(err, types.ErrTypeMismatch):
		return dberr.DatatypeMismatch
	}
	return dberr.InternalError
}

// streamSink writes rows to the client as the executor produces them.
type streamSink struct {
	c    *conn
	rows int
}

func (s *streamSink) Columns(names []string, ts []types.Type) error {
	s.c.rowDescription(names, ts)
	return nil
}

func (s *streamSink) Row(row []types.Value) error {
	s.c.dataRow(row)
	s.rows++
	if s.c.w.Buffered() > 64<<10 {
		return s.c.flush() // a slow reader hits the write deadline, ending the query
	}
	return nil
}

func (c *conn) simpleQuery(q string) {
	defer c.ready()
	stmts, err := sql.ParseAll(q)
	if err != nil {
		c.errorMsg(SQLState(err), err.Error())
		return
	}
	if len(stmts) == 0 {
		c.msg('I', nil)
		return
	}
	for _, st := range stmts {
		res, err := c.ss.ExecStream(st, &streamSink{c: c})
		if err != nil {
			c.errorMsg(SQLState(err), err.Error())
			return
		}
		if res.Columns != nil && !isSelect(st) { // SELECT rows were already streamed
			c.rowDescription(res.Columns, res.Types)
			for _, row := range res.Rows {
				c.dataRow(row)
			}
		}
		c.msg('C', cstr(nil, res.Tag))
	}
}

func isSelect(st sql.Statement) bool { _, ok := st.(*sql.Select); return ok }

func typeOID(t types.Type) (uint32, int16) {
	switch t {
	case types.Int:
		return oidInt8, 8
	case types.Float:
		return oidFloat8, 8
	case types.Bool:
		return oidBool, 1
	}
	return oidText, -1
}

func (c *conn) rowDescription(names []string, ts []types.Type) {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(names)))
	for i, name := range names {
		t := types.Text
		if i < len(ts) && ts[i] != types.Null {
			t = ts[i]
		}
		oid, size := typeOID(t)
		b = cstr(b, name)
		b = binary.BigEndian.AppendUint32(b, 0) // table oid
		b = binary.BigEndian.AppendUint16(b, 0) // attribute number
		b = binary.BigEndian.AppendUint32(b, oid)
		b = binary.BigEndian.AppendUint16(b, uint16(size))
		b = binary.BigEndian.AppendUint32(b, 0xFFFFFFFF) // type modifier -1
		b = binary.BigEndian.AppendUint16(b, 0)          // text format
	}
	c.msg('T', b)
}

func (c *conn) dataRow(row []types.Value) {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(row)))
	for _, v := range row {
		if v.IsNull() {
			b = binary.BigEndian.AppendUint32(b, 0xFFFFFFFF)
			continue
		}
		s := v.String()
		if v.T == types.Bool {
			s = map[bool]string{true: "t", false: "f"}[v.B]
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
		b = append(b, s...)
	}
	c.msg('D', b)
}
