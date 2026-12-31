// Command brickdb is the BrickDB command-line tool: an interactive SQL REPL
// and a PostgreSQL wire-protocol server.
//
//	brickdb [-c SQL] [-pool N] [-nosync] [DBFILE]      interactive shell / script runner
//	brickdb serve [-addr HOST:PORT] [DBFILE]            serve the PostgreSQL protocol
//	brickdb serve -node N -peers 1=H:P,2=H:P,3=H:P [-addr HOST:PORT] DBFILE
//	                                                    serve as one member of a replicated cluster
//
// DBFILE defaults to an in-memory database (a cluster member needs a file).
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kishorep26/brickdb/cluster"
	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/server"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/types"
	"github.com/kishorep26/brickdb/vfs"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		os.Exit(serve(os.Args[2:]))
	}
	os.Exit(repl(os.Args[1:]))
}

func openDB(path string, pool int, nosync bool) (*engine.DB, error) {
	db, err := engine.Open(path, &engine.Options{PoolFrames: pool, NoSyncCommit: nosync})
	if err != nil {
		return nil, err
	}
	if st := db.RecoveryStats(); st.Records > 0 {
		fmt.Fprintf(os.Stderr, "recovery: replayed %d log records (%d page changes redone, %d transaction(s) rolled back)\n",
			st.Records, st.Redone, st.Losers)
	}
	for _, w := range db.Warnings() {
		fmt.Fprintln(os.Stderr, "WARNING:", w)
	}
	return db, nil
}

func serve(args []string) int {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:5433", "listen address")
	pool := fs.Int("pool", 1024, "buffer pool size in 4 KiB pages")
	maxConns := fs.Int("max-conns", 64, "maximum concurrent connections")
	idle := fs.Duration("idle-timeout", 10*time.Minute, "close connections idle this long (0 = never)")
	insecure := fs.Bool("insecure", false, "allow listening on a non-loopback address without a password")
	nodeID := fs.Uint64("node", 0, "this node's id in a replicated cluster (enables replication)")
	peersFlag := fs.String("peers", "", "replication addresses of every cluster member, as ID=HOST:PORT,...")
	sqlPeers := fs.String("sql-peers", "", "client addresses of every member, as ID=HOST:PORT,... (used to tell clients where the leader is)")
	raftAddr := fs.String("raft-addr", "", "address to listen on for replication (default: this node's entry in -peers)")
	followerReads := fs.Bool("follower-reads", false, "answer reads on a node that is not the leader; such reads can be stale")
	_ = fs.Parse(args)
	password := os.Getenv("BRICKDB_PASSWORD") // an env var keeps it out of `ps` output
	if host := hostOf(*addr); !isLoopback(host) && password == "" && !*insecure {
		fmt.Fprintf(os.Stderr, "brickdb: refusing to listen on %s without a password: set BRICKDB_PASSWORD "+
			"(or pass -insecure). Authentication is cleartext and there is no TLS; use trusted networks only.\n", *addr)
		return 2
	}
	if *idle == 0 {
		*idle = -1
	}
	path := ":memory:"
	if fs.NArg() > 0 {
		path = fs.Arg(0)
	}
	db, err := openDB(path, *pool, false)
	if err != nil {
		fmt.Fprintln(os.Stderr, "brickdb:", err)
		return 1
	}
	logger := log.New(os.Stderr, "brickdb: ", log.LstdFlags)
	srvCfg := server.Config{Password: password, MaxConns: *maxConns, IdleTimeout: *idle}
	var srv *server.Server
	stopCluster := func() {}
	if *nodeID != 0 {
		member, err := joinCluster(db, path, clusterFlags{id: raft.NodeID(*nodeID), peers: *peersFlag, sqlPeers: *sqlPeers,
			raftAddr: *raftAddr, followerReads: *followerReads, insecure: *insecure}, logger)
		if err != nil {
			fmt.Fprintln(os.Stderr, "brickdb:", err)
			_ = db.Close()
			return 2
		}
		stopCluster = member.close
		srv = server.NewWithSessions(func() server.Session { return member.node.NewSession() }, srvCfg)
	} else {
		srv = server.NewWithConfig(db, srvCfg)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "brickdb:", err)
		stopCluster()
		_ = db.Close()
		return 1
	}
	srv.Logger = logger
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		_ = srv.Close()
	}()
	fmt.Fprintf(os.Stderr, "brickdb: serving %s on %s (connect with: psql -h %s -p %s)\n",
		path, ln.Addr(), hostOf(ln.Addr().String()), portOf(ln.Addr().String()))
	err = srv.Serve(ln)
	stopCluster()
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "brickdb:", err)
		return 1
	}
	return 0
}

type clusterFlags struct {
	id            raft.NodeID
	peers         string
	sqlPeers      string
	raftAddr      string
	followerReads bool
	insecure      bool
}

type clusterMember struct {
	node  *cluster.Node
	close func()
}

// parsePeers parses "1=host:port,2=host:port".
func parsePeers(s string) (map[raft.NodeID]string, error) {
	out := map[raft.NodeID]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.ParseUint(strings.TrimSpace(id), 10, 64)
		if !ok || err != nil || n == 0 {
			return nil, fmt.Errorf("bad peer %q: want ID=HOST:PORT with a positive ID", part)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("bad peer %q: %w", part, err)
		}
		if _, dup := out[raft.NodeID(n)]; dup {
			return nil, fmt.Errorf("peer %d is listed twice", n)
		}
		out[raft.NodeID(n)] = addr
	}
	return out, nil
}

// joinCluster starts this process as one member of a replicated cluster on
// the already open database.
func joinCluster(db *engine.DB, path string, f clusterFlags, logger *log.Logger) (*clusterMember, error) {
	if path == ":memory:" {
		return nil, errors.New("a cluster member needs a database file: a node that forgets its log and its vote when it restarts can break the cluster's guarantees")
	}
	peers, err := parsePeers(f.peers)
	if err != nil {
		return nil, fmt.Errorf("-peers: %w", err)
	}
	if peers[f.id] == "" {
		return nil, fmt.Errorf("-peers must list every member, including this node (%d)", f.id)
	}
	sqlAddrs, err := parsePeers(f.sqlPeers)
	if err != nil {
		return nil, fmt.Errorf("-sql-peers: %w", err)
	}
	listen := f.raftAddr
	if listen == "" {
		listen = peers[f.id]
	}
	if !isLoopback(hostOf(listen)) && !f.insecure {
		return nil, fmt.Errorf("refusing to accept replication connections on %s: they are neither authenticated nor encrypted. "+
			"Pass -insecure on a network you trust", listen)
	}
	ids := make([]raft.NodeID, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	st, err := raft.OpenFileStorage(vfs.OS{}, path+".raft.wal")
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	tr := cluster.NewTCPTransport(f.id, ln, peers)
	tr.Logger = logger
	node, err := cluster.Open(db, st, cluster.Config{ID: f.id, Peers: ids, SQLAddrs: sqlAddrs, Transport: tr,
		FollowerReads: f.followerReads, Logger: logger})
	if err != nil {
		_ = ln.Close()
		_ = st.Close()
		return nil, err
	}
	logger.Printf("node %d of %d, replicating on %s", f.id, len(ids), ln.Addr())
	return &clusterMember{node: node, close: func() {
		_ = node.Close()
		_ = st.Close()
	}}, nil
}

func hostOf(a string) string { h, _, _ := net.SplitHostPort(a); return h }

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
func portOf(a string) string { _, p, _ := net.SplitHostPort(a); return p }

func repl(args []string) int {
	fs := flag.NewFlagSet("brickdb", flag.ExitOnError)
	command := fs.String("c", "", "execute SQL and exit")
	pool := fs.Int("pool", 1024, "buffer pool size in 4 KiB pages")
	nosync := fs.Bool("nosync", false, "do not fsync the WAL at commit (faster, may lose recent commits on crash)")
	_ = fs.Parse(args)
	path := ":memory:"
	if fs.NArg() > 0 {
		path = fs.Arg(0)
	}
	db, err := openDB(path, *pool, *nosync)
	if err != nil {
		fmt.Fprintln(os.Stderr, "brickdb:", err)
		return 1
	}
	sh := &shell{db: db, s: db.NewSession(), out: os.Stdout}
	defer func() {
		_ = sh.s.Close()
		if err := db.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "brickdb:", err)
		}
	}()
	if *command != "" {
		if !sh.run(*command) {
			return 1
		}
		return 0
	}
	interactive := isTerminal(os.Stdin)
	if interactive {
		fmt.Printf("BrickDB — a relational database engine in Go. Database: %s\n", path)
		fmt.Println(`Type SQL terminated by ";" or \? for help.`)
	}
	if !sh.loop(os.Stdin, interactive) {
		return 1
	}
	return 0
}

func isTerminal(f *os.File) bool {
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}

type shell struct {
	db     *engine.DB
	s      *engine.Session
	out    io.Writer
	timing bool
	failed bool
}

func (sh *shell) loop(in io.Reader, interactive bool) bool {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	var buf strings.Builder
	prompt := func() {
		if !interactive {
			return
		}
		switch {
		case buf.Len() > 0:
			fmt.Print("brickdb-> ")
		case sh.s.InTransaction():
			fmt.Print("brickdb*> ")
		default:
			fmt.Print("brickdb=> ")
		}
	}
	prompt()
	for sc.Scan() {
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		if buf.Len() == 0 && strings.HasPrefix(trimmed, `\`) {
			if !sh.meta(trimmed) {
				return !sh.failed
			}
			prompt()
			continue
		}
		buf.WriteString(line)
		buf.WriteByte('\n')
		if complete(buf.String()) {
			sh.run(buf.String())
			buf.Reset()
		}
		prompt()
	}
	if strings.TrimSpace(buf.String()) != "" {
		sh.run(buf.String())
	}
	if interactive {
		fmt.Println()
	}
	return !sh.failed
}

// complete reports whether text ends with a semicolon outside of string
// literals, quoted identifiers and comments.
func complete(text string) bool {
	toks, err := sql.Lex(text)
	if err != nil {
		// unterminated string/comment: keep reading
		return false
	}
	return len(toks) >= 2 && toks[len(toks)-2].Kind == sql.TOp && toks[len(toks)-2].Text == ";"
}

func (sh *shell) meta(cmd string) bool {
	fields := strings.Fields(cmd)
	switch fields[0] {
	case `\q`, `\quit`:
		return false
	case `\?`, `\h`, `\help`:
		_, _ = fmt.Fprint(sh.out, `Meta commands:
  \dt            list tables
  \d TABLE       describe a table
  \timing        toggle query timing
  \stats         buffer pool and I/O counters
  \q             quit
SQL: CREATE TABLE/INDEX, DROP TABLE, INSERT, SELECT (joins, GROUP BY, HAVING,
ORDER BY, LIMIT/OFFSET, DISTINCT), UPDATE, DELETE, BEGIN/COMMIT/ROLLBACK,
EXPLAIN, CHECKPOINT, SHOW TABLES.
`)
	case `\dt`:
		sh.run("show tables;")
	case `\d`:
		if len(fields) < 2 {
			sh.run("show tables;")
			break
		}
		d, err := sh.db.Describe(fields[1])
		if err != nil {
			_, _ = fmt.Fprintln(sh.out, "ERROR:", err)
			sh.failed = true
			break
		}
		_, _ = fmt.Fprint(sh.out, d)
	case `\timing`:
		sh.timing = !sh.timing
		_, _ = fmt.Fprintf(sh.out, "Timing is %s.\n", map[bool]string{true: "on", false: "off"}[sh.timing])
	case `\stats`:
		_, _ = fmt.Fprintln(sh.out, sh.db.Stats())
	default:
		_, _ = fmt.Fprintf(sh.out, "invalid command %s; try \\?\n", fields[0])
	}
	return true
}

func (sh *shell) run(text string) bool {
	stmts, err := sql.ParseAll(text)
	if err != nil {
		_, _ = fmt.Fprintln(sh.out, "ERROR:", err)
		sh.failed = true
		return false
	}
	for _, st := range stmts {
		start := time.Now()
		res, err := sh.s.ExecStmt(st)
		if err != nil {
			_, _ = fmt.Fprintln(sh.out, "ERROR:", err)
			if errors.Is(err, engine.ErrDeadlockAborted) {
				_, _ = fmt.Fprintln(sh.out, "(transaction rolled back)")
			}
			sh.failed = true
			return false
		}
		printResult(sh.out, res)
		if sh.timing {
			_, _ = fmt.Fprintf(sh.out, "Time: %.3f ms\n", float64(time.Since(start).Microseconds())/1000)
		}
	}
	return true
}

// printResult renders a result in psql's aligned format.
func printResult(w io.Writer, r *engine.Result) {
	if r.Columns == nil {
		_, _ = fmt.Fprintln(w, r.Tag)
		return
	}
	widths := make([]int, len(r.Columns))
	cells := make([][]string, len(r.Rows))
	numeric := make([]bool, len(r.Columns))
	for i, c := range r.Columns {
		widths[i] = len([]rune(c))
	}
	for i, row := range r.Rows {
		cells[i] = make([]string, len(row))
		for j, v := range row {
			s := v.String()
			if v.IsNull() {
				s = ""
			}
			if v.T == types.Int || v.T == types.Float {
				numeric[j] = true
			}
			cells[i][j] = s
			widths[j] = max(widths[j], len([]rune(s)))
		}
	}
	pad := func(s string, n int, right bool) string {
		gap := strings.Repeat(" ", n-len([]rune(s)))
		if right {
			return gap + s
		}
		return s + gap
	}
	var hdr, sep []string
	for i, c := range r.Columns {
		hdr = append(hdr, " "+pad(c, widths[i], false)+" ")
		sep = append(sep, strings.Repeat("-", widths[i]+2))
	}
	_, _ = fmt.Fprintln(w, strings.TrimRight(strings.Join(hdr, "|"), " "))
	_, _ = fmt.Fprintln(w, strings.Join(sep, "+"))
	for _, row := range cells {
		var parts []string
		for j, s := range row {
			parts = append(parts, " "+pad(s, widths[j], numeric[j])+" ")
		}
		_, _ = fmt.Fprintln(w, strings.TrimRight(strings.Join(parts, "|"), " "))
	}
	n := len(r.Rows)
	_, _ = fmt.Fprintf(w, "(%d row%s)\n", n, map[bool]string{true: "", false: "s"}[n == 1])
}
