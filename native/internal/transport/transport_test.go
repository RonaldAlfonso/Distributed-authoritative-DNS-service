package transport

// The tests of tests/test_tcptransport.py, on real sockets.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

type inbox struct {
	mu     sync.Mutex
	frames [][]byte
}

func (b *inbox) deliver(f []byte) {
	b.mu.Lock()
	b.frames = append(b.frames, append([]byte{}, f...))
	b.mu.Unlock()
}

func (b *inbox) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.frames)
}

func waitFor(condition func() bool, timeout time.Duration) bool {
	end := time.Now().Add(timeout)
	for time.Now().Before(end) {
		if condition() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return condition()
}

func listen(t *testing.T, address string, deliver func([]byte)) *PeerServer {
	t.Helper()
	p, err := Listen(address, deliver)
	if err != nil {
		t.Fatal(err)
	}
	p.Start()
	t.Cleanup(p.Stop)
	return p
}

func pair(t *testing.T) (*Sender, *PeerServer, *inbox) {
	b := &inbox{}
	p := listen(t, "127.0.0.1:0", b.deliver)
	s := NewSender(map[string]string{"n2": p.Addr().String()})
	t.Cleanup(s.Stop)
	return s, p, b
}

func TestFramesArriveWholeAndInOrder(t *testing.T) {
	s, _, b := pair(t)
	for i := 0; i < 100; i++ {
		s.Send("n2", []byte(fmt.Sprintf("frame %d", i)))
	}
	if !waitFor(func() bool { return b.count() == 100 }, 2*time.Second) {
		t.Fatal(b.count())
	}
	for i, f := range b.frames {
		if string(f) != fmt.Sprintf("frame %d", i) {
			t.Fatalf("frame %d is %q", i, f)
		}
	}
	big := bytes.Repeat([]byte{7}, MaxFrame)
	s.Send("n2", big)
	if !waitFor(func() bool { return b.count() == 101 }, 2*time.Second) || !bytes.Equal(b.frames[100], big) {
		t.Fatal("a frame as large as a message can be did not arrive whole")
	}
}

func TestWhatCannotBeSentIsADroppedFrameAndNotAnError(t *testing.T) {
	s, _, b := pair(t)
	s.Send("n2", make([]byte, MaxFrame+1))
	s.Send("unknown", []byte("x"))
	time.Sleep(50 * time.Millisecond)
	if b.count() != 0 || s.Stats()["dropped"] != 2 {
		t.Fatal(s.Stats())
	}
}

func TestTheFirstFrameAfterAPeerRestartsIsNotLost(t *testing.T) {
	b := &inbox{}
	p := listen(t, "127.0.0.1:0", b.deliver)
	address := p.Addr().String()
	s := NewSender(map[string]string{"n2": address})
	defer s.Stop()
	s.Send("n2", []byte("before"))
	waitFor(func() bool { return b.count() == 1 }, time.Second)
	for round := 0; round < 5; round++ { // the peer restarts many times, on the same address
		p.Stop()
		p = listen(t, address, b.deliver)
		want := b.count() + 1
		s.Send("n2", []byte(fmt.Sprintf("after restart %d", round)))
		if !waitFor(func() bool { return b.count() == want }, time.Second) {
			t.Fatalf("round %d: the first frame after the restart was lost", round)
		}
	}
}

func TestAPeerThatIsDownCostsLittleAndIsReachedWhenItIsBack(t *testing.T) {
	probe, _ := net.Listen("tcp", "127.0.0.1:0")
	address := probe.Addr().String()
	probe.Close() // nobody listens there now
	s := NewSender(map[string]string{"n2": address})
	defer s.Stop()
	start := time.Now()
	s.Send("n2", []byte("lost"))
	s.Send("n2", []byte("lost too")) // within the retry interval: no new try
	if took := time.Since(start); took > ConnectTimeout+200*time.Millisecond {
		t.Fatalf("a peer that is down took %v", took)
	}
	if st := s.Stats(); st["dropped"] != 2 || st["connect_errors"] != 1 {
		t.Fatal(st)
	}
	b := &inbox{}
	listen(t, address, b.deliver)
	time.Sleep(Retry)
	s.Send("n2", []byte("back"))
	if !waitFor(func() bool { return b.count() == 1 }, time.Second) {
		t.Fatal("the peer is back and the frame did not arrive")
	}
}

func raw(t *testing.T, address string) net.Conn {
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestABadLengthClosesTheConnectionAndANewOneStillWorks(t *testing.T) {
	s, p, b := pair(t)
	for _, length := range []uint32{MaxFrame + 1, 0} {
		conn := raw(t, p.Addr().String())
		conn.Write(binary.BigEndian.AppendUint32(nil, length))
		conn.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := conn.Read(make([]byte, 1)); err == nil {
			t.Fatal("the connection stayed open")
		}
		conn.Close()
	}
	if p.Stats()["closed_bad"] != 2 {
		t.Fatal(p.Stats())
	}
	s.Send("n2", []byte("fine"))
	if !waitFor(func() bool { return b.count() == 1 }, time.Second) {
		t.Fatal("a good connection after bad ones")
	}
}

func TestAReceiverThatPanicsDoesNotEndTheConnectionAndIsReported(t *testing.T) {
	var mu sync.Mutex
	var got []string
	reported := 0
	p := listen(t, "127.0.0.1:0", func(f []byte) {
		mu.Lock()
		defer mu.Unlock()
		if string(f) == "boom" {
			panic("a defect of the receiver")
		}
		got = append(got, string(f))
	})
	p.OnError = func(where string, err error) {
		mu.Lock()
		reported++
		mu.Unlock()
	}
	s := NewSender(map[string]string{"n2": p.Addr().String()})
	defer s.Stop()
	s.Send("n2", []byte("boom"))
	s.Send("n2", []byte("after"))
	if !waitFor(func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 1 && reported == 1 }, time.Second) {
		t.Fatal(got, reported)
	}
	if s.Stats()["connects"] != 1 {
		t.Fatal("the connection was closed by a defect of the receiver")
	}
}

func TestConnectionsBeyondTheLimitAreRefusedAndTheOthersKeepWorking(t *testing.T) {
	s, p, b := pair(t)
	var conns []net.Conn
	for i := 0; i < MaxConnections; i++ {
		conns = append(conns, raw(t, p.Addr().String()))
	}
	waitFor(func() bool { return p.Stats()["connections"] == MaxConnections }, time.Second)
	extra := raw(t, p.Addr().String())
	extra.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := extra.Read(make([]byte, 1)); err == nil || p.Stats()["refused"] != 1 {
		t.Fatal("a connection beyond the limit was kept", p.Stats())
	}
	conns[0].Close()
	waitFor(func() bool { return p.Stats()["connections"] < MaxConnections }, time.Second)
	s.Send("n2", []byte("fine"))
	if !waitFor(func() bool { return b.count() == 1 }, time.Second) {
		t.Fatal("no room after a connection closed")
	}
	for _, c := range conns[1:] {
		c.Close()
	}
}

func TestStopClosesTheConnectionsAndFreesThePort(t *testing.T) {
	b := &inbox{}
	p, _ := Listen("127.0.0.1:0", b.deliver)
	p.Start()
	address := p.Addr().String()
	conn := raw(t, address)
	waitFor(func() bool { return p.Stats()["connections"] == 1 }, time.Second)
	p.Stop()
	conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("the connection stayed open")
	}
	again, err := Listen(address, b.deliver)
	if err != nil {
		t.Fatal("the port is not free:", err)
	}
	again.Stop()
}

func TestManySendersAtOnceLoseNoFrame(t *testing.T) {
	b := &inbox{}
	p := listen(t, "127.0.0.1:0", b.deliver)
	var wg sync.WaitGroup
	for k := 0; k < 8; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			s := NewSender(map[string]string{"n2": p.Addr().String()})
			defer s.Stop()
			for i := 0; i < 200; i++ {
				s.Send("n2", []byte(fmt.Sprintf("%d-%d", k, i)))
			}
		}(k)
	}
	wg.Wait()
	if !waitFor(func() bool { return b.count() == 1600 }, 3*time.Second) {
		t.Fatal(b.count())
	}
}

// brokenConn looks alive to the check before a write (a read times out) and fails the write: a connection the peer reset after the check.
type brokenConn struct{ net.Conn }

type timeoutError struct{}

func (timeoutError) Error() string   { return "timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func (brokenConn) Read([]byte) (int, error)         { return 0, timeoutError{} }
func (brokenConn) Write([]byte) (int, error)        { return 0, fmt.Errorf("connection reset by peer") }
func (brokenConn) Close() error                     { return nil }
func (brokenConn) SetReadDeadline(time.Time) error  { return nil }
func (brokenConn) SetWriteDeadline(time.Time) error { return nil }

func TestAWriteThatFailsIsSentOnceMoreOnANewConnection(t *testing.T) {
	s, _, b := pair(t)
	s.conns["n2"] = brokenConn{}
	s.Send("n2", []byte("not lost"))
	if !waitFor(func() bool { return b.count() == 1 }, time.Second) || s.Stats()["dropped"] != 0 {
		t.Fatal("the frame was lost with the broken connection", s.Stats())
	}
}

func TestASendDoesNotWaitToCheckTheConnection(t *testing.T) {
	// The check that the peer did not close the connection asks the socket and does not wait. A check with a read deadline cost every
	// frame the length of the deadline (1 ms), which capped a peer at under a thousand frames a second and added to every round of
	// replication.
	s, _, b := pair(t)
	s.Send("n2", []byte("warm"))
	const count = 500
	started := time.Now()
	for i := 0; i < count; i++ {
		s.Send("n2", []byte("frame"))
	}
	if took := time.Since(started); took > 250*time.Millisecond {
		t.Fatalf("%d sends took %v", count, took)
	}
	if !waitFor(func() bool { return b.count() == count+1 }, 3*time.Second) {
		t.Fatal(b.count())
	}
}

func TestAConnectionThatSendsNothingIsClosedAndThePeerReconnects(t *testing.T) {
	// A connection that never sends a frame must not hold one of the MaxConnections places forever; a real peer whose idle connection was
	// closed sends its next frame on a new one, and nothing is lost.
	saved := idleTimeout
	idleTimeout = 200 * time.Millisecond
	t.Cleanup(func() { idleTimeout = saved })
	s, p, b := pair(t)
	silent := raw(t, p.Addr().String())
	silent.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := silent.Read(make([]byte, 1)); err == nil || !waitFor(func() bool { return p.Stats()["closed_idle"] == 1 }, time.Second) {
		t.Fatal("the silent connection was kept", err, p.Stats())
	}
	s.Send("n2", []byte("one"))
	if !waitFor(func() bool { return b.count() == 1 }, time.Second) {
		t.Fatal("first frame")
	}
	time.Sleep(400 * time.Millisecond) // the sender's connection is idle too, and the server closes it
	s.Send("n2", []byte("two"))
	if !waitFor(func() bool { return b.count() == 2 }, time.Second) || s.Stats()["dropped"] != 0 {
		t.Fatal("the frame after an idle close was lost", s.Stats())
	}
}
