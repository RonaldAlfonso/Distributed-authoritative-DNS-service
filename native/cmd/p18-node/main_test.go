package main

// The process as the harness and the deploy see it (docs/architecture/node-process.md): the ready line, the exit statuses, the keys.
// The test binary runs itself as the node when P18_NODE_MAIN is set.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"p18/internal/control"
)

func TestMain(m *testing.M) {
	if os.Getenv("P18_NODE_MAIN") == "1" {
		os.Exit(run(os.Args[1:]))
	}
	os.Exit(m.Run())
}

func nodeProcess(args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "P18_NODE_MAIN=1")
	return cmd
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func keyFile(t *testing.T, dir string, mode os.FileMode) string {
	path := filepath.Join(dir, "cluster.key")
	os.WriteFile(path, []byte(strings.Repeat("ab", 32)+"\n"), mode)
	os.Chmod(path, mode)
	return path
}

func exitStatus(t *testing.T, cmd *exec.Cmd) (int, string) {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	if exit, ok := err.(*exec.ExitError); ok {
		return exit.ExitCode(), stderr.String()
	}
	if err != nil {
		t.Fatal(err)
	}
	return 0, stderr.String()
}

func TestABadArgumentIsStatus2WithOneLineThatSaysWhy(t *testing.T) {
	dir := t.TempDir()
	for _, args := range [][]string{
		{"--data", dir},               // no --id
		{"--id", "n1", "--data", dir}, // no key and no --no-cluster-key
		{"--id", "n1", "--data", dir, "--no-cluster-key", "--peer", "n1=127.0.0.1:1"}, // its own ID as a peer
		{"--id", "n1", "--data", dir, "--no-cluster-key", "--raft", "lease_ms=5000"},  // timers that break the rules
	} {
		status, stderr := exitStatus(t, nodeProcess(args...))
		if status != 2 || !strings.HasPrefix(stderr, "error: ") || strings.Count(stderr, "\n") != 1 {
			t.Fatalf("%v: status %d, %q", args, status, stderr)
		}
	}
}

func TestAKeyThatOthersCanReadIsRefused(t *testing.T) {
	dir := t.TempDir()
	status, stderr := exitStatus(t, nodeProcess("--id", "n1", "--data", dir, "--cluster-key-file", keyFile(t, dir, 0o644)))
	if status != 2 || !strings.Contains(stderr, "can be read by others") {
		t.Fatalf("status %d, %q", status, stderr)
	}
	if _, err := ReadClusterKey(keyFile(t, dir, 0o600)); err != nil {
		t.Fatal(err)
	}
}

func TestADiskThatCannotBeTrustedIsStatus1(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "store"), 0o755)
	os.WriteFile(filepath.Join(dir, "store", "meta"), []byte("damaged"), 0o644)
	os.WriteFile(filepath.Join(dir, "store", "hardstate"), []byte("damaged"), 0o644)
	status, stderr := exitStatus(t, nodeProcess("--id", "n1", "--data", dir, "--no-cluster-key", "--quiet"))
	if status != 1 || !strings.Contains(stderr, "its files cannot be trusted") {
		t.Fatalf("status %d, %q", status, stderr)
	}
}

func controlArgs(t *testing.T, dir string) ([]string, string) {
	token := filepath.Join(dir, "token")
	os.WriteFile(token, []byte("0123456789abcdef0123"), 0o600)
	return []string{"--id", "n1", "--data", dir, "--no-cluster-key", "--bootstrap", "--quiet", "--faults", "--control",
		fmt.Sprintf("127.0.0.1:%d", freePort(t)), "--control-token-file", token, "--peer-listen", fmt.Sprintf("127.0.0.1:%d", freePort(t)),
		"--dns", fmt.Sprintf("127.0.0.1:%d", freePort(t)), "--admin", fmt.Sprintf("127.0.0.1:%d", freePort(t))}, "0123456789abcdef0123"
}

func TestTheAdministrativeEndpointNeedsKeysOffTheLoopbackAndAKeyFileOthersCannotRead(t *testing.T) {
	dir := t.TempDir()
	base := []string{"--id", "n1", "--data", dir, "--no-cluster-key", "--bootstrap", "--quiet", "--peer-listen",
		fmt.Sprintf("127.0.0.1:%d", freePort(t)), "--dns", fmt.Sprintf("127.0.0.1:%d", freePort(t))}
	status, stderr := exitStatus(t, nodeProcess(append(base, "--admin", fmt.Sprintf("0.0.0.0:%d", freePort(t)))...))
	if status != 2 || !strings.Contains(stderr, "loopback") {
		t.Fatalf("no keys on 0.0.0.0: status %d, %q", status, stderr)
	}
	keys := filepath.Join(dir, "admin-keys.json")
	os.WriteFile(keys, []byte(`{"keys": []}`), 0o644)
	status, stderr = exitStatus(t, nodeProcess(append(base, "--admin-keys", keys, "--admin", fmt.Sprintf("0.0.0.0:%d", freePort(t)))...))
	if status != 2 || !strings.Contains(stderr, "must be 0600") {
		t.Fatalf("a key file others can read: status %d, %q", status, stderr)
	}
}

func TestAControlTokenThatOthersCanReadIsRefused(t *testing.T) {
	dir := t.TempDir()
	args, _ := controlArgs(t, dir)
	os.Chmod(filepath.Join(dir, "token"), 0o644)
	status, stderr := exitStatus(t, nodeProcess(args...))
	if status != 2 || !strings.Contains(stderr, "can be read by others") {
		t.Fatalf("status %d, %q", status, stderr)
	}
}

func TestTheControlChannelReadsPausesResumesAndStopsTheNode(t *testing.T) {
	dir := t.TempDir()
	args, token := controlArgs(t, dir)
	cmd, ready, _ := start(t, dir, args...)
	address := fmt.Sprintf("127.0.0.1:%d", int(ready["control"].(float64)))
	call := func(name string, fields map[string]any) (any, error) {
		return control.Call(address, token, name, 3*time.Second, fields)
	}
	if _, err := control.Call(address, "wrong token 0123456789", "stats", time.Second, nil); err == nil || err.Error() != "wrong token" {
		t.Fatal("a wrong token was taken:", err)
	}
	var leader any
	end := time.Now().Add(10 * time.Second)
	for time.Now().Before(end) && leader == nil {
		if s, err := call("status", map[string]any{"wait": 1}); err == nil {
			leader = s.(map[string]any)["leader"]
		}
		time.Sleep(100 * time.Millisecond)
	}
	if leader != "n1" {
		t.Fatal("the status never named a leader")
	}
	query := "00070100000100000000000003777777076578616d706c6503636f6d0000010001" // www.example.com A
	seen, err := call("observe", map[string]any{"wire": query})
	if err != nil || seen.(map[string]any)["regime"] != "fresh" || seen.(map[string]any)["reply"] == "" {
		t.Fatal(seen, err)
	}
	if answer, err := call("fault", map[string]any{"command": map[string]any{"do": "pause"}}); err != nil || answer.(map[string]any)["paused"] != true {
		t.Fatal(answer, err)
	}
	if seen, err := call("observe", map[string]any{"wire": query}); err != nil || seen != nil {
		t.Fatal("a paused node answered a query:", seen, err)
	}
	if _, err := call("status", map[string]any{"wait": 0.3}); err == nil || !strings.HasPrefix(err.Error(), "NoAnswer") {
		t.Fatal("a paused loop answered a read:", err)
	}
	if answer, _ := call("fault", map[string]any{"command": map[string]any{"do": "bogus"}}); answer.(map[string]any)["ok"] != false {
		t.Fatal(answer)
	}
	call("fault", map[string]any{"command": map[string]any{"do": "resume"}})
	if _, err := call("status", map[string]any{"wait": 2}); err != nil {
		t.Fatal("the node did not go on after resume:", err)
	}
	stats, err := call("stats", nil)
	if err != nil || stats.(map[string]any)["faults"] == nil || stats.(map[string]any)["disk"] == nil {
		t.Fatal(stats, err)
	}
	call("stop", nil)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("stop on the control channel is status 0:", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the node did not stop")
	}
}

func TestACrashPointEndsTheProcessAsIfKilled(t *testing.T) {
	dir := t.TempDir()
	args, token := controlArgs(t, dir)
	cmd, ready, _ := start(t, dir, args...)
	address := fmt.Sprintf("127.0.0.1:%d", int(ready["control"].(float64)))
	// the node of a group of one records its vote when it elects itself, an election timeout after it starts
	answer, err := control.Call(address, token, "fault", 3*time.Second, map[string]any{"command": map[string]any{"do": "crash_at",
		"point": "before_hardstate"}})
	if err != nil || answer.(map[string]any)["armed"] != "before_hardstate" {
		t.Fatal(answer, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 137 {
			t.Fatal("the process did not end at the crash point:", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the crash point was never reached")
	}
	// what it had not written is not on its disk: a new process starts on it, with no vote recorded
	if _, err := os.Stat(filepath.Join(dir, "store", "hardstate")); err == nil {
		t.Fatal("the hard state was written although the trap was before it")
	}
}

// start runs a node and waits for its ready line.
func start(t *testing.T, dir string, args ...string) (*exec.Cmd, map[string]any, *bufio.Scanner) {
	cmd := nodeProcess(args...)
	out, _ := cmd.StdoutPipe()
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	lines := bufio.NewScanner(out)
	lines.Buffer(make([]byte, 1<<16), 1<<20)
	ready := make(chan string, 1)
	go func() {
		for lines.Scan() {
			if text := lines.Text(); strings.Contains(text, `"event": "ready"`) {
				ready <- text
				return
			}
		}
	}()
	select {
	case line := <-ready:
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		return cmd, fields, lines
	case <-time.After(10 * time.Second):
		t.Fatal("no ready line")
	}
	return nil, nil, nil
}

func TestTheReadyLineIsWrittenAsTheHarnessReadsItAndSIGTERMIsStatus0(t *testing.T) {
	dir := t.TempDir()
	peerPort, dnsPort, adminPort := freePort(t), freePort(t), freePort(t)
	cmd, ready, _ := start(t, dir, "--id", "n1", "--data", dir, "--no-cluster-key", "--bootstrap", "--quiet",
		"--peer-listen", fmt.Sprintf("127.0.0.1:%d", peerPort), "--dns", fmt.Sprintf("127.0.0.1:%d", dnsPort), "--admin", fmt.Sprintf("127.0.0.1:%d", adminPort))
	if ready["node"] != "n1" || int(ready["peers"].(float64)) != peerPort || ready["dns"].([]any)[1].(float64) != float64(dnsPort) ||
		ready["admin"].([]any)[0] != "127.0.0.1" || ready["admin"].([]any)[1].(float64) != float64(adminPort) {
		t.Fatal(ready)
	}
	end := time.Now().Add(10 * time.Second) // a group of one elects itself after one election timeout
	for time.Now().Before(end) {
		if data, _ := os.ReadFile(filepath.Join(dir, "events.jsonl")); bytes.Contains(data, []byte(`"event":"role"`)) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("SIGTERM after running normally is status 0:", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the node did not stop on SIGTERM")
	}
	if data, err := os.ReadFile(filepath.Join(dir, "events.jsonl")); err != nil || !bytes.Contains(data, []byte(`"event":"role"`)) {
		t.Fatal("the events are not in <data>/events.jsonl")
	}
}

func TestThreeProcessesElectALeaderAndAnotherAfterItIsKilled(t *testing.T) {
	root := t.TempDir()
	key := keyFile(t, root, 0o600)
	ports := map[string]int{}
	for _, id := range []string{"n1", "n2", "n3"} {
		ports[id] = freePort(t)
	}
	procs := map[string]*exec.Cmd{}
	events := map[string]string{}
	for _, id := range []string{"n1", "n2", "n3"} {
		args := []string{"--id", id, "--cluster", "test", "--data", filepath.Join(root, id), "--cluster-key-file", key, "--bootstrap", "--quiet",
			"--peer-listen", fmt.Sprintf("127.0.0.1:%d", ports[id]), "--dns", fmt.Sprintf("127.0.0.1:%d", freePort(t)),
			"--admin", fmt.Sprintf("127.0.0.1:%d", freePort(t))}
		for other, port := range ports {
			if other != id {
				args = append(args, "--peer", fmt.Sprintf("%s=127.0.0.1:%d", other, port))
			}
		}
		procs[id], _, _ = start(t, root, args...)
		events[id] = filepath.Join(root, id, "events.jsonl")
	}
	leaderOf := func(id string) (string, uint64) {
		data, _ := os.ReadFile(events[id])
		leader, term := "", uint64(0)
		for _, line := range bytes.Split(data, []byte("\n")) {
			var e map[string]any
			if json.Unmarshal(line, &e) == nil && e["event"] == "role" {
				leader, _ = e["leader"].(string)
				term = uint64(e["term"].(float64))
			}
		}
		return leader, term
	}
	agreed := func(ids ...string) (string, uint64) {
		first, term := leaderOf(ids[0])
		for _, id := range ids[1:] {
			if l, t2 := leaderOf(id); l != first || t2 != term {
				return "", 0
			}
		}
		return first, term
	}
	var leader string
	var term uint64
	end := time.Now().Add(15 * time.Second)
	for leader == "" && time.Now().Before(end) {
		time.Sleep(100 * time.Millisecond)
		leader, term = agreed("n1", "n2", "n3")
	}
	if leader == "" {
		t.Fatal("three processes did not agree on a leader")
	}
	procs[leader].Process.Kill() // a crash, not a stop
	procs[leader].Wait()
	var rest []string
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != leader {
			rest = append(rest, id)
		}
	}
	var next string
	var nextTerm uint64
	end = time.Now().Add(15 * time.Second)
	for (next == "" || next == leader) && time.Now().Before(end) {
		time.Sleep(100 * time.Millisecond)
		next, nextTerm = agreed(rest...)
	}
	if next == "" || next == leader || nextTerm <= term {
		t.Fatalf("after killing %s: leader %q in term %d", leader, next, nextTerm)
	}
}
