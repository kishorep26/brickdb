package cluster

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/kishorep26/brickdb/raft"
)

// Transport carries Raft messages between nodes. Delivery is best effort:
// messages may be lost, duplicated or reordered, which Raft tolerates.
type Transport interface {
	// Start begins delivering incoming messages to handle, which must not
	// block.
	Start(handle func(raft.Message)) error
	// Send queues messages for delivery and returns at once.
	Send(msgs []raft.Message)
	// Close stops the transport and waits for its goroutines.
	Close() error
}

// TCPTransport is a Transport over TCP. Each node keeps one outgoing
// connection per peer, redialled with backoff, and accepts one incoming
// connection per peer. A connection starts with a hello naming the sender;
// after that it carries length-prefixed messages in one direction.
//
// There is no authentication or encryption: run it on a private network.
type TCPTransport struct {
	id     raft.NodeID
	ln     net.Listener
	peers  map[raft.NodeID]*tcpPeer
	Logger *log.Logger

	mu     sync.Mutex
	conns  map[net.Conn]bool
	handle func(raft.Message)
	stopc  chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

type tcpPeer struct {
	addr string
	out  chan raft.Message
}

const (
	helloMagic    = "BRKPEER\x01"
	maxMessage    = 64 << 20
	peerQueue     = 1024
	dialTimeout   = time.Second
	writeTimeout  = 5 * time.Second
	maxDialBackof = time.Second
)

// NewTCPTransport returns a transport for node id that accepts peers on ln
// and dials the other nodes at addrs (an entry for id itself is ignored).
func NewTCPTransport(id raft.NodeID, ln net.Listener, addrs map[raft.NodeID]string) *TCPTransport {
	t := &TCPTransport{id: id, ln: ln, peers: map[raft.NodeID]*tcpPeer{}, conns: map[net.Conn]bool{},
		stopc: make(chan struct{}), Logger: log.New(io.Discard, "", 0)}
	for peer, addr := range addrs {
		if peer != id {
			t.peers[peer] = &tcpPeer{addr: addr, out: make(chan raft.Message, peerQueue)}
		}
	}
	return t
}

// Start implements Transport.
func (t *TCPTransport) Start(handle func(raft.Message)) error {
	t.handle = handle
	t.wg.Add(1)
	go t.accept()
	for id, p := range t.peers {
		t.wg.Add(1)
		go t.dial(id, p)
	}
	return nil
}

// Send implements Transport. A message for a peer whose queue is full is
// dropped: the peer is unreachable or slow, and Raft will resend.
func (t *TCPTransport) Send(msgs []raft.Message) {
	for _, m := range msgs {
		if p := t.peers[m.To]; p != nil {
			select {
			case p.out <- m:
			default:
			}
		}
	}
}

// Close implements Transport.
func (t *TCPTransport) Close() error {
	t.once.Do(func() {
		close(t.stopc)
		_ = t.ln.Close()
		t.mu.Lock()
		for c := range t.conns {
			_ = c.Close()
		}
		t.mu.Unlock()
	})
	t.wg.Wait()
	return nil
}

// track registers a connection so Close can interrupt it; it reports false
// if the transport is already closing.
func (t *TCPTransport) track(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.stopc:
		return false
	default:
	}
	t.conns[c] = true
	return true
}

func (t *TCPTransport) untrack(c net.Conn) {
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
	_ = c.Close()
}

func (t *TCPTransport) dial(id raft.NodeID, p *tcpPeer) {
	defer t.wg.Done()
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-t.stopc:
			return
		default:
		}
		c, err := net.DialTimeout("tcp", p.addr, dialTimeout)
		if err != nil || !t.track(c) {
			if err == nil {
				_ = c.Close()
			}
			select {
			case <-t.stopc:
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, maxDialBackof)
			continue
		}
		backoff = 50 * time.Millisecond
		if err := t.writeLoop(c, p); err != nil {
			t.Logger.Printf("raft transport: connection to node %d: %v", id, err)
		}
		t.untrack(c)
	}
}

func (t *TCPTransport) writeLoop(c net.Conn, p *tcpPeer) error {
	w := bufio.NewWriterSize(c, 64<<10)
	hello := append([]byte(helloMagic), make([]byte, 8)...)
	binary.LittleEndian.PutUint64(hello[len(helloMagic):], uint64(t.id))
	_ = c.SetWriteDeadline(time.Now().Add(writeTimeout))
	if _, err := w.Write(hello); err != nil {
		return err
	}
	var buf []byte
	for {
		var m raft.Message
		select {
		case <-t.stopc:
			return nil
		case m = <-p.out:
		}
		buf = appendMessage(buf[:0], m)
		var hdr [4]byte
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(buf)))
		_ = c.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := w.Write(buf); err != nil {
			return err
		}
		if len(p.out) == 0 { // nothing else waiting: push it out now
			if err := w.Flush(); err != nil {
				return err
			}
		}
	}
}

func (t *TCPTransport) accept() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.stopc:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if !t.track(c) {
			_ = c.Close()
			return
		}
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			// readLoop returns only when the connection is over. A peer that
			// hung up, or our own shutdown, is not worth a log line.
			if err := t.readLoop(c); !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				t.Logger.Printf("raft transport: connection from %s: %v", c.RemoteAddr(), err)
			}
			t.untrack(c)
		}()
	}
}

func (t *TCPTransport) readLoop(c net.Conn) error {
	r := bufio.NewReaderSize(c, 64<<10)
	hello := make([]byte, len(helloMagic)+8)
	_ = c.SetReadDeadline(time.Now().Add(writeTimeout))
	if _, err := io.ReadFull(r, hello); err != nil {
		return err
	}
	_ = c.SetReadDeadline(time.Time{})
	if string(hello[:len(helloMagic)]) != helloMagic {
		return errors.New("not a BrickDB peer")
	}
	from := raft.NodeID(binary.LittleEndian.Uint64(hello[len(helloMagic):]))
	if t.peers[from] == nil {
		return fmt.Errorf("node %d is not a member of this cluster", from)
	}
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return err
		}
		n := binary.LittleEndian.Uint32(hdr[:])
		if n > maxMessage {
			return fmt.Errorf("message of %d bytes is too large", n)
		}
		// Read in bounded steps, so a length header alone cannot make this
		// allocate maxMessage bytes.
		buf := make([]byte, 0, min(n, 64<<10))
		for uint32(len(buf)) < n {
			chunk := min(n-uint32(len(buf)), 64<<10)
			buf = append(buf, make([]byte, chunk)...)
			if _, err := io.ReadFull(r, buf[uint32(len(buf))-chunk:]); err != nil {
				return err
			}
		}
		m, err := decodeMessage(buf)
		if err != nil {
			return err
		}
		if m.From != from || m.To != t.id {
			return fmt.Errorf("message from %d to %d on a connection from %d to %d", m.From, m.To, from, t.id)
		}
		t.handle(m)
	}
}
