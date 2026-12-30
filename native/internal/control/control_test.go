package control

// The tests of tests/test_control.py.

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const token = "0123456789abcdef-token"

func handlers() map[string]Handler {
	return map[string]Handler{
		"echo":  func(r map[string]any) (any, error) { return r["value"], nil },
		"none":  func(map[string]any) (any, error) { return nil, nil },
		"fails": func(map[string]any) (any, error) { return nil, errors.New("ValueError: it went wrong") },
		"stop":  func(map[string]any) (any, error) { return map[string]any{}, nil },
	}
}

func TestTheAnswersOfOneRequestLine(t *testing.T) {
	s := &Server{token: []byte(token), handlers: handlers()}
	cases := []struct {
		line string
		want string
	}{
		{`{"token":"` + token + `","cmd":"echo","value":7}`, "map[data:7 ok:true]"},
		{`{"token":"` + token + `","cmd":"none"}`, "map[data:<nil> ok:true]"},
		{`{"token":"` + token + `","cmd":"stop"}`, "map[data:map[] ok:true]"},
		{`{"token":"wrong","cmd":"echo"}`, "map[error:wrong token ok:false]"},
		{`{"cmd":"echo"}`, "map[error:wrong token ok:false]"},
		{`{"token":7,"cmd":"echo"}`, "map[error:wrong token ok:false]"},
		{`[1,2]`, "map[error:the request is not an object ok:false]"},
		{`not json`, "map[error:the request is not JSON ok:false]"},
		{`{"token":"` + token + `","cmd":"nope"}`, "map[error:no such command: nope ok:false]"},
		{`{"token":"` + token + `","cmd":"fails"}`, "map[error:ValueError: it went wrong ok:false]"},
	}
	for _, c := range cases {
		if got := fmt.Sprint(s.Answer([]byte(c.line))); got != c.want {
			t.Errorf("%s: %s, want %s", c.line, got, c.want)
		}
	}
	if got := s.Answer([]byte(strings.Repeat("x", MaxRequest+1))); got["ok"] != false {
		t.Fatal("a request that is too long was taken")
	}
}

func serve(t *testing.T) *Server {
	s, err := Listen("127.0.0.1:0", token, handlers())
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	t.Cleanup(s.Stop)
	return s
}

func TestAClientGetsTheDataAndNeverItWithAnotherToken(t *testing.T) {
	s := serve(t)
	address := s.Addr().String()
	if data, err := Call(address, token, "echo", time.Second, map[string]any{"value": "hi"}); err != nil || data != "hi" {
		t.Fatal(data, err)
	}
	if data, err := Call(address, "another token 0123456", "echo", time.Second, map[string]any{"value": "hi"}); err == nil || data != nil {
		t.Fatal("another token got the data")
	}
	if _, err := Call(address, token, "fails", time.Second, nil); err == nil || err.Error() != "ValueError: it went wrong" {
		t.Fatal(err)
	}
	probe, _ := net.Listen("tcp", "127.0.0.1:0")
	nobody := probe.Addr().String()
	probe.Close()
	if _, err := Call(nobody, token, "echo", time.Second, nil); err == nil {
		t.Fatal("nobody listening is not an error")
	}
}

func TestAConnectionThatSendsNothingDoesNotHoldUpOthersAndManyClientsAtOnce(t *testing.T) {
	s := serve(t)
	silent, _ := net.Dial("tcp", s.Addr().String())
	defer silent.Close()
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			data, err := Call(s.Addr().String(), token, "echo", 2*time.Second, map[string]any{"value": float64(i)})
			if err != nil || data != float64(i) {
				errs <- fmt.Errorf("client %d: %v %v", i, data, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestTheTokenFileMustBePrivateAndASensibleLength(t *testing.T) {
	dir := t.TempDir()
	write := func(text string, mode os.FileMode) string {
		path := filepath.Join(dir, fmt.Sprintf("t%d", len(text)))
		os.WriteFile(path, []byte(text), mode)
		os.Chmod(path, mode)
		return path
	}
	if got, err := ReadToken(write(token+"\n", 0o600)); err != nil || got != token {
		t.Fatal(got, err)
	}
	for _, path := range []string{write(token+"x", 0o644), write("short", 0o600), write(strings.Repeat("a", 129), 0o600),
		write("has a space inside it", 0o600)} {
		if _, err := ReadToken(path); err == nil {
			t.Fatalf("%s was taken", path)
		}
	}
}

func TestAWaitOutsideItsRangeIsAnError(t *testing.T) {
	if got, err := Wait(map[string]any{}, 5*time.Second); err != nil || got != 5*time.Second {
		t.Fatal(got, err)
	}
	if got, err := Wait(map[string]any{"wait": json.Number("0.4")}, 5*time.Second); err != nil || got != 400*time.Millisecond {
		t.Fatal(got, err)
	}
	for _, bad := range []any{json.Number("-1"), json.Number("11"), json.Number("1e9"), json.Number("NaN"), "5", true} {
		if _, err := Wait(map[string]any{"wait": bad}, 5*time.Second); err == nil || !strings.HasPrefix(err.Error(), "ValueError: ") {
			t.Fatalf("%v: %v", bad, err)
		}
	}
}

func TestConnectionsBeyondTheLimitAreToldBusyAndTheChannelStillAnswers(t *testing.T) {
	s := serve(t)
	var silent []net.Conn
	for i := 0; i < MaxConnections; i++ {
		conn, err := net.Dial("tcp", s.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		silent = append(silent, conn)
	}
	time.Sleep(100 * time.Millisecond) // every one of them is being served
	extra, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	extra.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, _ := bufio.NewReader(extra).ReadString('\n')
	extra.Close()
	if strings.TrimSpace(line) != `{"error":"busy","ok":false}` {
		t.Fatalf("%q", line)
	}
	silent[0].Close()
	if !eventually(func() bool {
		data, err := Call(s.Addr().String(), token, "echo", time.Second, map[string]any{"value": "back"})
		return err == nil && data == "back"
	}) {
		t.Fatal("no place again after a connection closed")
	}
	for _, conn := range silent[1:] {
		conn.Close()
	}
}

func eventually(condition func() bool) bool {
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if condition() {
			return true
		}
	}
	return false
}
