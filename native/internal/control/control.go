package control

// The control channel of a node started for failure tests: one JSON request per line over TCP, one JSON answer per line (test plan
// section 7). Port of src/p18/adapters/control.py.
//
// It exists so that a test harness can do to a real process what the scenarios ask for and the process cannot see from outside: put a
// fault into its network, its clock, its disk or its loop (fault), read its status without the administrative endpoint (status), ask
// it a DNS question and learn in which regime it answered (observe), read its counters (stats), and make it stop (stop).
//
// It is not part of the service. A node opens it only when started with --control and --faults, and every request must carry the token
// of --control-token-file, compared in constant time.
//
//	{"token": "...", "cmd": "status", "wait": 0.4}                 -> {"ok": true, "data": {...}}
//	{"token": "...", "cmd": "fault", "command": {"do": "pause"}}   -> {"ok": true, "data": {"ok": true, ...}}
//	{"token": "...", "cmd": "observe", "wire": "<hex of a query>"} -> {"ok": true, "data": {"reply": "<hex>", "regime": "fresh", "divergent": false}}
//	{"token": "...", "cmd": "stats"}                               -> {"ok": true, "data": {...}}
//	{"token": "...", "cmd": "stop"}                                -> {"ok": true, "data": {}}, then the process ends as on SIGTERM
//
// A wrong token, a request that is not JSON or too long, or a command that does not exist is {"ok": false, "error": "..."}. At most
// MaxConnections are served at once: one more is told {"ok": false, "error": "busy"} and closed, so connections that say nothing cannot
// pile up for IOTimeout each.

import (
	"bufio"
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	MaxRequest     = 64 * 1024
	IOTimeout      = 15 * time.Second
	MaxConnections = 64
	MaxWait        = 10 * time.Second // the longest a handler may be asked to wait: the connection itself lasts IOTimeout
)

// Wait is the "wait" of a request, in seconds, or fallback when it has none. A wait that is not a number from 0 to MaxWait is an error:
// a handler never waits longer than the connection that asked can last.
func Wait(request map[string]any, fallback time.Duration) (time.Duration, error) {
	value, present := request["wait"]
	if !present {
		return fallback, nil
	}
	number, ok := value.(json.Number)
	if !ok {
		return 0, fmt.Errorf("ValueError: wait is a number of seconds")
	}
	seconds, err := number.Float64()
	if err != nil || seconds != seconds || seconds < 0 || seconds > MaxWait.Seconds() {
		return 0, fmt.Errorf("ValueError: wait is from 0 to %g seconds", MaxWait.Seconds())
	}
	return time.Duration(seconds * float64(time.Second)), nil
}

// Handler answers one command; an error becomes ok: false.
type Handler func(request map[string]any) (any, error)

type Server struct {
	token    []byte
	handlers map[string]Handler
	listener net.Listener
	slots    chan struct{} // one per connection being served
	wg       sync.WaitGroup
	once     sync.Once
}

// Listen opens the channel at address.
func Listen(address, token string, handlers map[string]Handler) (*Server, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	return &Server{token: []byte(token), handlers: handlers, listener: l, slots: make(chan struct{}, MaxConnections)}, nil
}

func (s *Server) Addr() net.Addr { return s.listener.Addr() }

func (s *Server) Start() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				return
			}
			select {
			case s.slots <- struct{}{}:
			default: // full: say so at once, without reading the request
				conn.SetWriteDeadline(time.Now().Add(time.Second))
				conn.Write([]byte(`{"error":"busy","ok":false}` + "\n"))
				conn.Close()
				continue
			}
			s.wg.Add(1)
			go s.serve(conn)
		}
	}()
}

func (s *Server) Stop() {
	s.once.Do(func() { s.listener.Close() })
	s.wg.Wait()
}

func (s *Server) serve(conn net.Conn) {
	defer s.wg.Done()
	defer func() { <-s.slots }()
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(IOTimeout))
	var data []byte
	buf := make([]byte, 4096)
	for !bytes.Contains(data, []byte("\n")) && len(data) <= MaxRequest {
		n, err := conn.Read(buf)
		data = append(data, buf[:n]...)
		if err != nil {
			if n == 0 && len(data) == 0 {
				return
			}
			break
		}
	}
	answer, _ := json.Marshal(s.Answer(data))
	conn.Write(append(answer, '\n'))
}

// Answer is the answer to one request line, apart from the socket so that it can be tried alone.
func (s *Server) Answer(data []byte) (out map[string]any) {
	if len(data) > MaxRequest {
		return map[string]any{"ok": false, "error": fmt.Sprintf("the request is longer than %d bytes", MaxRequest)}
	}
	var raw any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&raw); err != nil {
		return map[string]any{"ok": false, "error": "the request is not JSON"}
	}
	request, ok := raw.(map[string]any)
	if !ok {
		return map[string]any{"ok": false, "error": "the request is not an object"}
	}
	given, ok := request["token"].(string)
	if !ok || subtle.ConstantTimeCompare([]byte(given), s.token) != 1 {
		return map[string]any{"ok": false, "error": "wrong token"}
	}
	cmd, _ := request["cmd"].(string)
	handler, ok := s.handlers[cmd]
	if !ok {
		return map[string]any{"ok": false, "error": fmt.Sprintf("no such command: %v", request["cmd"])}
	}
	defer func() {
		if r := recover(); r != nil {
			out = map[string]any{"ok": false, "error": fmt.Sprint(r)}
		}
	}()
	result, err := handler(request)
	if err != nil {
		return map[string]any{"ok": false, "error": err.Error()}
	}
	return map[string]any{"ok": true, "data": result}
}

// ReadToken reads the token of the channel: 16 to 128 visible characters with no space, in a file that others cannot read.
func ReadToken(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("the control token file %s cannot be read: %v", path, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("the control token file %s cannot be read: %v", path, err)
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return "", fmt.Errorf("the control token file %s can be read by others (mode %o): use 0600", path, mode)
	}
	text := strings.TrimSpace(string(data))
	visible := true
	for _, r := range text {
		visible = visible && unicode.IsPrint(r) && r != ' '
	}
	if len(text) < 16 || len(text) > 128 || !visible {
		return "", errors.New("the control token is 16 to 128 visible characters with no space")
	}
	return text, nil
}

// Call sends one command and returns the data of the answer: what a harness does (ControlClient of control.py).
func Call(address, token, cmd string, timeout time.Duration, fields map[string]any) (any, error) {
	request := map[string]any{"token": token, "cmd": cmd}
	for k, v := range fields {
		request[k] = v
	}
	line, _ := json.Marshal(request)
	conn, err := net.DialTimeout("tcp", address, min(timeout, 2*time.Second))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return nil, err
	}
	reply, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return nil, errors.New("the node closed the connection without answering")
	}
	var answer map[string]any
	if err := json.Unmarshal(reply, &answer); err != nil {
		return nil, err
	}
	if ok, _ := answer["ok"].(bool); !ok {
		return nil, fmt.Errorf("%v", answer["error"])
	}
	return answer["data"], nil
}
