package control

// The tests of tests/test_control.py.

import (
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
