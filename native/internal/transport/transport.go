package transport

// The transport between nodes over TCP, with the standard library only (AR-01 section 3.1, the Transport port). Port of
// src/p18/adapters/tcptransport.py.
//
// Sender is the sending side: Send(dst, frame) writes one frame to the peer dst and never fails, as a network never promises delivery.
// PeerServer is the receiving side: it accepts connections from the peers and hands every frame to deliver. A frame on the wire is a
// four-byte big-endian length and then the frame the core made (msg), which carries its own MAC when the group has a key: a peer that
// cannot make a valid frame is heard and ignored by the core, and nothing here decides who may talk.
//
// Rules, in the order the failures come:
//
//   - A peer that is down, slow or unreachable costs the sender at most ConnectTimeout per try, and a try is made at most once every
//     Retry; in between the frames for that peer are dropped. The runtime gives each peer a goroutine and a bounded queue of its own, so
//     one peer that does not answer delays no other peer and never the node loop.
//   - A connection that the peer closed (it was restarted, or it closed a connection that stayed idle for IdleTimeout) is found before the
//     frame is written: nothing is ever sent back on a connection, so a connection with anything to read was closed by the peer. The frame
//     then goes on a new connection at once. Without this the first frame after a restart was written to a
//     dead connection and lost, and an election reply is such a frame: it delayed an election by a whole election timeout. A write that
//     fails or takes longer than SendTimeout closes the connection and the frame is sent once more on a new one; only when that fails too
//     is it dropped.
//   - A length above MaxFrame or of zero, a message that stops half way for ReadTimeout, a connection that sends nothing for IdleTimeout,
//     and a connection above MaxConnections are closed. The idle limit keeps connections that never send a frame from holding the places
//     of the peers forever; a peer whose connection was closed for it reconnects with its next frame.
//   - Nothing ends a goroutine and nothing is lost: an accept that fails is counted and tried again after a wait that doubles up to a
//     second, and every failure a handler caught goes to OnError.

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"time"

	"p18/internal/msg"
	"p18/internal/obs"
)

const (
	MaxFrame       = msg.MaxBody + 4096 // the header, the body and the MAC, with room
	ConnectTimeout = 500 * time.Millisecond
	SendTimeout    = 2 * time.Second
	ReadTimeout    = 10 * time.Second // for the rest of a message once its first byte has come
	IdleTimeout    = 30 * time.Second // for the first byte of the next message: the leader's heartbeats come far more often
	Retry          = 250 * time.Millisecond
	MaxConnections = 64
)

var idleTimeout = IdleTimeout // a variable so that a test can shorten it

// Sender is the sending side. Peers maps a node ID to the host:port of its PeerServer. It is used by one goroutine per peer.
type Sender struct {
	OnError obs.OnError
	peers   map[string]string
	mu      sync.Mutex // guards the maps and the counts; a peer's own connection is used only by that peer's goroutine
	conns   map[string]net.Conn
	failed  map[string]time.Time
	counts  map[string]int64
	now     func() time.Time
}

func NewSender(peers map[string]string) *Sender {
	return &Sender{peers: peers, conns: map[string]net.Conn{}, failed: map[string]time.Time{}, counts: map[string]int64{}, now: time.Now}
}

func (s *Sender) count(name string) {
	s.mu.Lock()
	s.counts[name]++
	s.mu.Unlock()
}

// Send writes one frame to dst. It never fails: a frame lost is what the protocol expects of a network.
func (s *Sender) Send(dst string, frame []byte) {
	defer func() {
		if r := recover(); r != nil {
			s.count("dropped")
			obs.Report(s.OnError, "transport.send", obs.Failure(r))
		}
	}()
	address, ok := s.peers[dst]
	if !ok || len(frame) > MaxFrame {
		s.count("dropped")
		return
	}
	data := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(frame)), uint32(len(frame)))
	data = append(data, frame...)
	s.mu.Lock()
	conn := s.conns[dst]
	s.mu.Unlock()
	if conn != nil && !usable(conn) {
		s.close(dst, false) // the peer closed it: this is not a failure of the peer, which may be back already
		conn = nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		if conn == nil {
			if conn = s.connect(dst, address); conn == nil {
				break
			}
		}
		conn.SetWriteDeadline(s.now().Add(SendTimeout))
		if _, err := conn.Write(data); err == nil {
			s.count("sent")
			return
		}
		s.close(dst, false)
		conn = nil // a second try on a new connection, at once
	}
	s.count("dropped")
}

func (s *Sender) connect(dst, address string) net.Conn {
	s.mu.Lock()
	last, failedBefore := s.failed[dst]
	s.mu.Unlock()
	if failedBefore && s.now().Sub(last) < Retry {
		return nil
	}
	conn, err := net.DialTimeout("tcp", address, ConnectTimeout)
	if err != nil { // includes a name that does not resolve yet: the container of the peer may not be up
		s.mu.Lock()
		s.failed[dst] = s.now()
		s.counts["connect_errors"]++
		s.mu.Unlock()
		return nil
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		tcp.SetNoDelay(true)
	}
	s.mu.Lock()
	delete(s.failed, dst)
	s.conns[dst] = conn
	s.counts["connects"]++
	s.mu.Unlock()
	return conn
}

// usable says whether an idle connection is still open at the other end. Nothing is ever sent back on it, so if there is anything to read
// (data, or the end) the peer closed it or broke the protocol, and either way it is not to be used. The socket is asked at once, with a
// peek that does not wait (MSG_PEEK|MSG_DONTWAIT): a read with a short deadline cost every frame the length of the deadline, which capped
// a peer at under a thousand frames a second and added to every round of replication.
func usable(conn net.Conn) bool {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return true // not a socket (a test's connection): the write says whether it works
	}
	rawConn, err := tcp.SyscallConn()
	if err != nil {
		return false
	}
	alive := false
	var one [1]byte
	err = rawConn.Read(func(fd uintptr) bool {
		_, _, peekErr := syscall.Recvfrom(int(fd), one[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		alive = errors.Is(peekErr, syscall.EAGAIN) || errors.Is(peekErr, syscall.EWOULDBLOCK) || errors.Is(peekErr, syscall.EINTR)
		return true // done: never wait for the socket to become readable
	})
	return err == nil && alive
}

func (s *Sender) close(dst string, remember bool) {
	s.mu.Lock()
	conn := s.conns[dst]
	delete(s.conns, dst)
	if remember {
		s.failed[dst] = s.now()
	}
	s.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
}

// Stop closes every connection.
func (s *Sender) Stop() {
	s.mu.Lock()
	dsts := make([]string, 0, len(s.conns))
	for dst := range s.conns {
		dsts = append(dsts, dst)
	}
	s.mu.Unlock()
	for _, dst := range dsts {
		s.close(dst, true)
	}
}

func (s *Sender) Stats() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int64{"sent": 0, "dropped": 0, "connects": 0, "connect_errors": 0}
	for k, v := range s.counts {
		out[k] = v
	}
	return out
}

// PeerServer is the receiving side: deliver is called, on the goroutine of the connection, for every whole frame.
type PeerServer struct {
	OnError  obs.OnError
	deliver  func([]byte)
	listener net.Listener
	stop     chan struct{}
	done     sync.WaitGroup
	mu       sync.Mutex
	open     map[net.Conn]struct{}
	counts   map[string]int64
}

// Listen binds the peer port at host:port (port 0: any free port).
func Listen(address string, deliver func([]byte)) (*PeerServer, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	return &PeerServer{deliver: deliver, listener: l, stop: make(chan struct{}), open: map[net.Conn]struct{}{},
		counts: map[string]int64{}}, nil
}

func (p *PeerServer) Addr() net.Addr { return p.listener.Addr() }

func (p *PeerServer) count(name string) {
	p.mu.Lock()
	p.counts[name]++
	p.mu.Unlock()
}

func (p *PeerServer) Start() {
	p.done.Add(1)
	go p.accept()
}

func (p *PeerServer) Stop() {
	select {
	case <-p.stop:
		return
	default:
	}
	close(p.stop)
	p.listener.Close()
	p.mu.Lock()
	for conn := range p.open {
		conn.Close()
	}
	p.mu.Unlock()
	p.done.Wait()
}

func (p *PeerServer) Stats() map[string]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[string]int64{"received": 0, "accepted": 0, "refused": 0, "closed_bad": 0, "accept_errors": 0}
	for k, v := range p.counts {
		out[k] = v
	}
	out["connections"] = int64(len(p.open))
	return out
}

func (p *PeerServer) stopping() bool {
	select {
	case <-p.stop:
		return true
	default:
		return false
	}
}

// accept takes peers until the server stops. An accept that fails for a reason that will pass is counted and tried again after a wait:
// this is the only door of the node for its peers, and a goroutine that ended on the first error would leave a node that sends but is
// never heard.
func (p *PeerServer) accept() {
	defer p.done.Done()
	failures := 0
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			if p.stopping() || errors.Is(err, net.ErrClosed) {
				return
			}
			p.count("accept_errors")
			obs.Report(p.OnError, "transport.accept", err)
			wait := min(time.Second, time.Duration(50<<min(failures, 8))*time.Millisecond)
			select {
			case <-p.stop:
				return
			case <-time.After(wait):
			}
			failures++
			continue
		}
		failures = 0
		p.mu.Lock()
		full := len(p.open) >= MaxConnections
		if !full {
			p.open[conn] = struct{}{}
		}
		p.mu.Unlock()
		if full {
			p.count("refused")
			conn.Close()
			continue
		}
		p.count("accepted")
		p.done.Add(1)
		go p.serve(conn)
	}
}

func (p *PeerServer) serve(conn net.Conn) {
	defer p.done.Done()
	defer func() {
		if r := recover(); r != nil {
			obs.Report(p.OnError, "transport.serve", obs.Failure(r))
		}
		p.mu.Lock()
		delete(p.open, conn)
		p.mu.Unlock()
		conn.Close()
	}()
	var header [4]byte
	for !p.stopping() {
		conn.SetReadDeadline(time.Now().Add(idleTimeout)) // a quiet peer is normal for a while: heartbeats stop when the sender is cut off
		if _, err := io.ReadFull(conn, header[:1]); err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				p.count("closed_idle")
			}
			return
		}
		conn.SetReadDeadline(time.Now().Add(ReadTimeout))
		if _, err := io.ReadFull(conn, header[1:]); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[:])
		if length > MaxFrame || length == 0 {
			p.count("closed_bad")
			return
		}
		frame := make([]byte, length)
		if _, err := io.ReadFull(conn, frame); err != nil {
			return
		}
		p.count("received")
		p.deliverGuarded(frame)
	}
}

// deliverGuarded hands a frame on: a defect of the receiver must not end the connection of a healthy peer.
func (p *PeerServer) deliverGuarded(frame []byte) {
	defer func() {
		if r := recover(); r != nil {
			obs.Report(p.OnError, "transport.deliver", obs.Failure(r))
		}
	}()
	p.deliver(frame)
}
