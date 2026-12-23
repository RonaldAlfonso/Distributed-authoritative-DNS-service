// Command p18-node is one node of the service as an operating-system process (component A7), with the command line, the ready line and
// the exit statuses of docs/architecture/node-process.md. Port of src/p18/adapters/server.py.
//
// What the process does, in order: read the cluster key (and refuse a file that others can read), recover the node from <data>/store (a
// disk that cannot be trusted stops it: exit status 1, and it never restarts by itself on that), open the listeners (peers, DNS over UDP
// and TCP), write the ready line, and run until SIGTERM or SIGINT (exit 0). If the node stops itself, for instance because a write to its
// disk failed, the process stays up: its status says stopped and why, it answers DNS until its data are no longer current and then
// SERVFAIL, and it exits with status 1 when it is stopped. The events go to <data>/events.jsonl and to standard output.
//
// Not built here yet: the administrative endpoint (A4, lane A), which takes the --admin and --admin-keys flags, and the control channel
// with fault injection (A12, T4). A node started with --faults or --control says so and exits with status 2.
package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"p18/internal/config"
	"p18/internal/fsstore"
	"p18/internal/node"
	"p18/internal/obs"
	"p18/internal/ports"
	"p18/internal/raft"
	"p18/internal/runtime"
	"p18/internal/transport"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

// ReadClusterKey reads the cluster key: 64 to 128 hexadecimal digits in a file that others cannot read.
func ReadClusterKey(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("the cluster key file %s cannot be read: %v", path, unwrap(err))
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the cluster key file %s cannot be read: %v", path, unwrap(err))
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return nil, fmt.Errorf("the cluster key file %s can be read by others (mode %o): use 0600", path, mode)
	}
	key, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, fmt.Errorf("the cluster key file %s holds something that is not hexadecimal", path)
	}
	if len(key) < 32 || len(key) > 64 {
		return nil, fmt.Errorf("the cluster key must be 32 to 64 bytes (64 to 128 hexadecimal digits), not %d bytes", len(key))
	}
	return key, nil
}

func unwrap(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// raftConfig is the default configuration with the timers the command line gave.
func raftConfig(given map[string]int64) raft.Config {
	c := raft.DefaultConfig()
	fields := map[string]*int64{"heartbeat_ms": &c.HeartbeatMs, "election_min_ms": &c.ElectionMinMs, "election_max_ms": &c.ElectionMaxMs,
		"lease_ms": &c.LeaseMs, "stepdown_ms": &c.StepdownMs, "stale_window_ms": &c.StaleWindowMs, "max_batch": &c.MaxBatch,
		"snapshot_chunk": &c.SnapshotChunk}
	for name, value := range given {
		if name == "quorum_timeout_ms" {
			v := value
			c.QuorumTimeoutMs = &v
		} else {
			*fields[name] = value
		}
	}
	return c
}

func nodeConfig(n config.Node, key []byte) node.Config {
	c := node.DefaultConfig(n.Cluster, n.ID, n.PeerIDs(), uint64(time.Now().UnixMilli()))
	c.Key, c.Raft, c.Bootstrap = key, raftConfig(n.Raft), n.Bootstrap
	for name, v := range n.NodeOptions {
		switch name {
		case "admin_timeout_ms":
			c.AdminTimeoutMs = float64(v)
		case "view_refresh_ms":
			c.ViewRefreshMs = float64(v)
		case "max_entry_bytes":
			c.MaxEntryBytes = int(v)
		case "snapshot_every":
			c.SnapshotEvery = uint64(v)
		case "log_keep":
			c.LogKeep = uint64(v)
		case "hint_every_ms":
			c.HintEveryMs = float64(v)
		case "max_write_rate":
			c.MaxWriteRate = int(v) // 0 is no limit on the rate of writes
		case "write_burst":
			c.WriteBurst = int(v)
		}
	}
	return c
}

// process is what build makes: the runtime and the listeners, nothing started.
type process struct {
	runtime *runtime.Runtime
	server  *transport.PeerServer
	sender  *transport.Sender
	sink    *obs.Sink
}

// startError is a failure to build the node, with the exit status it gives.
type startError struct {
	status int
	text   string
}

func (e *startError) Error() string { return e.text }

func build(n config.Node) (*process, error) {
	if n.Faults || n.Control != nil {
		return nil, &startError{2, "the control channel and fault injection are not built in the Go node yet (work package of A12 and T4)"}
	}
	var key []byte
	if n.ClusterKeyFile != "" {
		var err error
		if key, err = ReadClusterKey(n.ClusterKeyFile); err != nil {
			return nil, &startError{2, err.Error()}
		}
	}
	peers := map[string]string{}
	for id, address := range n.Peers {
		peers[id] = net.JoinHostPort(address.Host, strconv.Itoa(address.Port))
	}
	if err := os.MkdirAll(n.Data, 0o755); err != nil {
		return nil, &startError{2, err.Error()}
	}
	files, err := fsstore.Open(filepath.Join(n.Data, "store"))
	if err != nil {
		return nil, &startError{2, err.Error()}
	}
	events := n.Events
	if events == "" {
		events = filepath.Join(n.Data, "events.jsonl")
	}
	if err := os.MkdirAll(filepath.Dir(events), 0o755); err != nil {
		return nil, &startError{2, err.Error()}
	}
	fileSink, err := obs.NewFile(events)
	if err != nil {
		return nil, &startError{2, err.Error()}
	}
	var sink ports.Sink = fileSink
	if !n.Quiet {
		sink = obs.Tee{fileSink, obs.NewStream(os.Stdout)}
	}
	sender := transport.NewSender(peers)
	cfg := nodeConfig(n, key)
	rt, err := runtime.Recover(cfg, files, sender, runtime.Options{Sink: sink, DNSHost: n.DNS.Host, DNSPort: n.DNS.Port,
		SegmentSize: n.FileOptions["segment_size"]})
	if err != nil {
		files.Close()
		var rerr *runtime.RecoveryError
		if errors.As(err, &rerr) {
			return nil, &startError{1, "this node does not start, its files cannot be trusted: " + rerr.Reason}
		}
		return nil, &startError{2, err.Error()}
	}
	sender.OnError = rt.ReportError // a frame that could not be sent goes to the events of the node
	server, err := transport.Listen(net.JoinHostPort(n.PeerListen.Host, strconv.Itoa(n.PeerListen.Port)), rt.Deliver)
	if err != nil {
		rt.Stop()
		return nil, &startError{2, err.Error()}
	}
	server.OnError = rt.ReportError
	return &process{rt, server, sender, fileSink}, nil
}

// readyLine is the line the harness waits for: a JSON object with sorted keys, written as Python's json.dumps writes it, so that the
// text "event": "ready" is found as it is.
func readyLine(id string, peerPort int, dnsAddress string) string {
	host, port, _ := net.SplitHostPort(dnsAddress)
	dnsPort, _ := strconv.Atoi(port)
	hostJSON, _ := json.Marshal(host)
	idJSON, _ := json.Marshal(id)
	return fmt.Sprintf(`{"admin": null, "dns": [%s, %d], "event": "ready", "node": %s, "peers": %d}`, hostJSON, dnsPort, idJSON, peerPort)
}

func run(args []string) int {
	n, err := config.Parse(args, os.Stderr)
	if err != nil {
		if errors.Is(err, config.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return 2
	}
	p, err := build(n)
	if err != nil {
		status := 2
		var serr *startError
		if errors.As(err, &serr) {
			status = serr.status
		}
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return status
	}
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	if err := p.runtime.Start(); err != nil {
		p.server.Stop()
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return 2
	}
	p.server.Start()
	fmt.Println(readyLine(n.ID, p.server.Addr().(*net.TCPAddr).Port, p.runtime.DNSAddress()))
	code, said := 0, false
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for running := true; running; {
		select {
		case <-signals:
			running = false
		case <-ticker.C:
			if reason := p.runtime.StoppedReason(); reason != "" && reason != "stopped" && !said {
				// The node stopped itself (a write to its disk failed, DS-03 6.5). The process stays up: its status says why, and it
				// answers DNS from the last data it proved current until the window W ends. It exits with status 1 when it is stopped.
				fmt.Fprintf(os.Stderr, "error: the node stopped: %s\n", reason)
				code, said = 1, true
			}
		}
	}
	p.server.Stop()
	p.runtime.Stop()
	p.sender.Stop()
	p.sink.Close()
	return code
}
