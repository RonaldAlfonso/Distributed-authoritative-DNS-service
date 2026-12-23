package config

import (
	"io"
	"strings"
	"testing"
)

// The command line that tests/livecluster.py gives a node started for the scenarios.
func TestTheHarnessCommandLine(t *testing.T) {
	n, err := Parse([]string{
		"--id", "n0", "--cluster", "scn", "--data", "/tmp/d/n0", "--cluster-key-file", "/tmp/k/cluster.key",
		"--admin-keys", "/tmp/k/admin-keys.json", "--peer-listen", "127.0.0.1:7001", "--dns", "127.0.0.1:5301",
		"--admin", "127.0.0.1:8801", "--quiet", "--peer", "n1=127.0.0.1:7002", "--peer", "n2=127.0.0.1:7003",
		"--raft", "heartbeat_ms=20", "--node-option", "max_write_rate=0", "--file-option", "segment_size=4096", "--bootstrap",
		"--events", "/tmp/e/events-n0.jsonl", "--faults", "--fault-seed", "300", "--control", "127.0.0.1:9001",
		"--control-token-file", "/tmp/k/control.token",
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if n.ID != "n0" || n.Cluster != "scn" || !n.Bootstrap || !n.Faults || !n.Quiet || n.FaultSeed != 300 {
		t.Fatalf("%+v", n)
	}
	if got := strings.Join(n.PeerIDs(), ","); got != "n1,n2" || n.Peers["n2"].Port != 7003 {
		t.Fatalf("peers %v", n.Peers)
	}
	if n.Raft["heartbeat_ms"] != 20 || n.NodeOptions["max_write_rate"] != 0 || n.FileOptions["segment_size"] != 4096 {
		t.Fatalf("options %v %v %v", n.Raft, n.NodeOptions, n.FileOptions)
	}
	if n.Control == nil || n.Control.String() != "127.0.0.1:9001" || n.DNS.String() != "127.0.0.1:5301" {
		t.Fatalf("addresses %v %v", n.Control, n.DNS)
	}
}

func TestTheDefaults(t *testing.T) {
	n, err := Parse([]string{"--id", "n1", "--data", "/data", "--no-cluster-key"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if n.Cluster != "p18" || n.PeerListen.String() != "0.0.0.0:7000" || n.DNS.Port != 5353 || n.Admin.Port != 8800 || n.Control != nil {
		t.Fatalf("%+v", n)
	}
}

// Each refusal of server.py, with a part of its message.
func TestWhatIsRefused(t *testing.T) {
	base := []string{"--id", "n1", "--data", "/d", "--no-cluster-key"}
	cases := map[string][]string{
		"--id is required":                     {"--data", "/d", "--no-cluster-key"},
		"--data is required":                   {"--id", "n1", "--no-cluster-key"},
		"--cluster-key-file is required":       {"--id", "n1", "--data", "/d"},
		"not this node's":                      append(base, "--peer", "n1=h:1"),
		"not repeated":                         append(base, "--peer", "n2=h:1", "--peer", "n2=h:2"),
		"--peer n2 is HOST:PORT":               append(base, "--peer", "n2=h:70000"),
		`--raft has no "nope"`:                 append(base, "--raft", "nope=1"),
		"--node-option is NAME=NUMBER":         append(base, "--node-option", "log_keep=x"),
		"--faults needs --control":             append(base, "--faults"),
		"--control is for a node":              append(base, "--control", "h:1"),
		"--control needs --control-token-file": append(base, "--faults", "--control", "h:1"),
		"unexpected argument":                  append(base, "extra"),
	}
	for want, args := range cases {
		if _, err := Parse(args, io.Discard); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}
