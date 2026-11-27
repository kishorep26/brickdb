// Package server exposes a BrickDB database over a subset of the PostgreSQL
// v3 wire protocol, enough for psql and other clients that use the simple
// query protocol.
//
// Supported: SSL negotiation (declined), startup without authentication,
// simple queries ('Q') with multiple statements, RowDescription/DataRow in
// text format, CommandComplete, ErrorResponse with SQLSTATE codes,
// EmptyQueryResponse, ReadyForQuery with transaction status, and Terminate.
// Extended-protocol messages (Parse/Bind/Execute/...) are answered with an
// error, followed by ReadyForQuery at the next Sync.
package server

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"

	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/types"
)

const (
	protocolV3   = 196608
	sslRequest   = 80877103
	gssRequest   = 80877104
	cancelReq    = 80877102
	maxMsgLength = 16 << 20

	oidBool   = 16
	oidInt8   = 20
	oidText   = 25
	oidFloat8 = 701
)

// Server accepts PostgreSQL-protocol connections.
type Server struct {
	db     *engine.DB
	Logger *log.Logger

	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]bool
	closed bool
	wg     sync.WaitGroup
	nextID uint32
}

// New returns a server for db.
func New(db *engine.DB) *Server {
	return &Server{db: db, conns: map[net.Conn]bool{}, Logger: log.New(io.Discard, "", 0)}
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
	c  net.Conn
	r  *bufio.Reader
	w  *bufio.Writer
	ss *engine.Session
}

func (s *Server) handle(nc net.Conn, id uint32) {
	defer func() { _ = nc.Close() }()
	c := &conn{c: nc, r: bufio.NewReader(nc), w: bufio.NewWriter(nc)}
	if err := c.startup(id); err != nil {
		s.Logger.Printf("conn %d: startup: %v", id, err)
		return
	}
	c.ss = s.db.NewSession()
	defer func() { _ = c.ss.Close() }()
	s.Logger.Printf("conn %d: ready", id)
	inError := false // extended protocol: skip until Sync after an error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				s.Logger.Printf("conn %d: %v", id, err)
			}
			return
		}
		switch typ {
		case 'Q':
			c.simpleQuery(strings.TrimRight(string(body), "\x00"))
		case 'X':
			return
		case 'S':
			inError = false
			c.ready()
		case 'H':
			// Flush: nothing buffered beyond what we write eagerly
		case 'P', 'B', 'D', 'E', 'C', 'F':
			if !inError {
				c.errorMsg("0A000", "extended query protocol is not supported by BrickDB; use simple queries")
				inError = true
			}
		default:
			c.errorMsg("08P01", fmt.Sprintf("unsupported message type %q", typ))
			c.ready()
		}
		if err := c.w.Flush(); err != nil {
			return
		}
	}
}

func (c *conn) readStartup() (uint32, []byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:4])
	if n < 8 || n > 10000 {
		return 0, nil, fmt.Errorf("bad startup length %d", n)
	}
	body := make([]byte, n-8)
	if _, err := io.ReadFull(c.r, body); err != nil {
		return 0, nil, err
	}
	return binary.BigEndian.Uint32(hdr[4:]), body, nil
}

func (c *conn) startup(id uint32) error {
	for {
		code, _, err := c.readStartup()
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

func (c *conn) readMsg() (byte, []byte, error) {
	typ, err := c.r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lb [4]byte
	if _, err := io.ReadFull(c.r, lb[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(lb[:])
	if n < 4 || n > maxMsgLength {
		return 0, nil, fmt.Errorf("bad message length %d", n)
	}
	body := make([]byte, n-4)
	if _, err := io.ReadFull(c.r, body); err != nil {
		return 0, nil, err
	}
	return typ, body, nil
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

// SQLState maps an engine error to a PostgreSQL error code.
func SQLState(err error) string {
	var se *sql.SyntaxError
	if errors.As(err, &se) {
		return "42601"
	}
	m := err.Error()
	switch {
	case strings.Contains(m, "unique constraint"):
		return "23505"
	case strings.Contains(m, "not-null constraint"):
		return "23502"
	case strings.Contains(m, "table") && strings.Contains(m, "does not exist"):
		return "42P01"
	case strings.Contains(m, "column") && strings.Contains(m, "does not exist"):
		return "42703"
	case strings.Contains(m, "already exists"):
		return "42P07"
	case strings.Contains(m, "deadlock"):
		return "40P01"
	case strings.Contains(m, "lock wait timeout"):
		return "55P03"
	case strings.Contains(m, "division by zero"):
		return "22012"
	case strings.Contains(m, "type mismatch"), strings.Contains(m, "must be boolean"):
		return "42804"
	case strings.Contains(m, "transaction"):
		return "25000"
	}
	return "XX000"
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
		res, err := c.ss.ExecStmt(st)
		if err != nil {
			c.errorMsg(SQLState(err), err.Error())
			return
		}
		if res.Columns != nil {
			c.rowDescription(res)
			for _, row := range res.Rows {
				c.dataRow(row)
			}
		}
		c.msg('C', cstr(nil, res.Tag))
	}
}

func columnOID(res *engine.Result, i int) (uint32, int16) {
	for _, row := range res.Rows {
		switch row[i].T {
		case types.Int:
			return oidInt8, 8
		case types.Float:
			return oidFloat8, 8
		case types.Bool:
			return oidBool, 1
		case types.Text:
			return oidText, -1
		}
	}
	return oidText, -1
}

func (c *conn) rowDescription(res *engine.Result) {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(res.Columns)))
	for i, name := range res.Columns {
		oid, size := columnOID(res, i)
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
