package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"sort"
	"strconv"
	"strings"
)

// Address is HOST:PORT. Host is kept as written (an address or a name), as server.py does.
type Address struct {
	Host string
	Port int
}

func (a Address) String() string {
	if strings.Contains(a.Host, ":") {
		return "[" + a.Host + "]:" + strconv.Itoa(a.Port)
	}
	return a.Host + ":" + strconv.Itoa(a.Port)
}

// ParseAddress reads HOST:PORT with a port from 1 to 65535. The host is everything before the last colon, as in server.py.
func ParseAddress(text, what string) (Address, error) {
	i := strings.LastIndexByte(text, ':')
	if i <= 0 {
		return Address{}, fmt.Errorf("%s is HOST:PORT, not %q", what, text)
	}
	host, port := text[:i], text[i+1:]
	n, err := strconv.Atoi(port)
	if err != nil || n <= 0 || n >= 65536 || strings.TrimLeft(port, "0123456789") != "" {
		return Address{}, fmt.Errorf("%s is HOST:PORT, not %q", what, text)
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		if _, err := netip.ParseAddr(host[1 : len(host)-1]); err == nil {
			host = host[1 : len(host)-1]
		}
	}
	return Address{host, n}, nil
}

// The names that --raft, --node-option and --file-option accept: the fields of raft.Config and of NodeConfig that server.py lets the
// command line set.
var (
	RaftFields = []string{"heartbeat_ms", "election_min_ms", "election_max_ms", "lease_ms", "stepdown_ms", "stale_window_ms", "max_batch",
		"snapshot_chunk", "quorum_timeout_ms"}
	NodeOptions = []string{"admin_timeout_ms", "view_refresh_ms", "max_entry_bytes", "snapshot_every", "log_keep", "hint_every_ms",
		"max_write_rate", "write_burst"}
	FileOptions = []string{"segment_size"}
)

// Node is the configuration of one node process, from its command line (docs/architecture/node-process.md).
type Node struct {
	ID             string
	Cluster        string
	Peers          map[string]Address // the other members of the group, by ID
	Bootstrap      bool               // a founder of a new group
	Data           string
	ClusterKeyFile string
	NoClusterKey   bool
	AdminKeys      string
	PeerListen     Address
	DNS            Address
	Admin          Address
	Raft           map[string]int64 // only the timers given; the rest keep their defaults
	NodeOptions    map[string]int64 // max_write_rate 0 is no limit
	FileOptions    map[string]int64
	Faults         bool
	FaultSeed      int64
	Control        *Address
	ControlToken   string
	Events         string
	Quiet          bool
}

// PeerIDs returns the IDs of the other members, sorted.
func (n Node) PeerIDs() []string {
	ids := make([]string, 0, len(n.Peers))
	for id := range n.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

type repeated []string

func (r *repeated) String() string     { return strings.Join(*r, ",") }
func (r *repeated) Set(v string) error { *r = append(*r, v); return nil }

func pairs(items []string, what string, allowed []string) (map[string]int64, error) {
	out := map[string]int64{}
	for _, item := range items {
		name, value, _ := strings.Cut(item, "=")
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s is NAME=NUMBER, not %q", what, item)
		}
		ok := false
		for _, a := range allowed {
			ok = ok || a == name
		}
		if !ok {
			sorted := append([]string{}, allowed...)
			sort.Strings(sorted)
			return nil, fmt.Errorf("%s has no %q (it has %s)", what, name, strings.Join(sorted, ", "))
		}
		out[name] = n
	}
	return out, nil
}

// ErrHelp is returned when the command line asked for the usage text.
var ErrHelp = flag.ErrHelp

// Parse reads the command line of a node process with the flags and the rules of src/p18/adapters/server.py. The usage text, and
// nothing else, goes to usage.
func Parse(args []string, usage io.Writer) (Node, error) {
	fs := flag.NewFlagSet("p18-node", flag.ContinueOnError)
	fs.SetOutput(usage)
	var n Node
	var peers, raftOpts, nodeOpts, fileOpts repeated
	var peerListen, dns, admin, control string
	fs.StringVar(&n.ID, "id", "", "the ID of this node in the group, for example n1")
	fs.StringVar(&n.Cluster, "cluster", "p18", "the name of the group; a frame of another group is dropped")
	fs.Var(&peers, "peer", "ID=HOST:PORT of another node of the group; repeat for each")
	fs.BoolVar(&n.Bootstrap, "bootstrap", false, "this node is a founder of a new group (first start only)")
	fs.StringVar(&n.Data, "data", "", "the directory where the node keeps its files and its events")
	fs.StringVar(&n.ClusterKeyFile, "cluster-key-file", "", "the key of the group in hexadecimal, mode 0600")
	fs.BoolVar(&n.NoClusterKey, "no-cluster-key", false, "no MAC on the frames between nodes (tests only)")
	fs.StringVar(&n.AdminKeys, "admin-keys", "", "admin-keys.json: the endpoint then takes signed requests only")
	fs.StringVar(&peerListen, "peer-listen", "0.0.0.0:7000", "HOST:PORT of the peer port")
	fs.StringVar(&dns, "dns", "0.0.0.0:5353", "HOST:PORT of DNS, UDP and TCP")
	fs.StringVar(&admin, "admin", "0.0.0.0:8800", "HOST:PORT of the administrative endpoint")
	fs.Var(&raftOpts, "raft", "NAME=MS, a timer of raft.Config")
	fs.Var(&nodeOpts, "node-option", "NAME=N, an option of NodeConfig; max_write_rate=0 is no limit")
	fs.Var(&fileOpts, "file-option", "segment_size=N, the size of a log segment in bytes")
	fs.BoolVar(&n.Faults, "faults", false, "FOR TESTS: take fault commands on the control channel")
	fs.Int64Var(&n.FaultSeed, "fault-seed", 0, "fixes which frames the loss and delay faults pick")
	fs.StringVar(&control, "control", "", "FOR TESTS: HOST:PORT of the control channel; needs --faults and --control-token-file")
	fs.StringVar(&n.ControlToken, "control-token-file", "", "the token of the control channel, mode 0600")
	fs.StringVar(&n.Events, "events", "", "where the events go (default <data>/events.jsonl)")
	fs.BoolVar(&n.Quiet, "quiet", false, "do not copy the events to standard output")
	if err := fs.Parse(args); err != nil {
		return Node{}, err
	}
	if fs.NArg() > 0 {
		return Node{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if n.ID == "" {
		return Node{}, errors.New("--id is required")
	}
	if n.Data == "" {
		return Node{}, errors.New("--data is required")
	}
	n.Peers = map[string]Address{}
	for _, spec := range peers {
		name, where, _ := strings.Cut(spec, "=")
		if _, seen := n.Peers[name]; name == "" || name == n.ID || seen {
			return Node{}, fmt.Errorf("--peer is ID=HOST:PORT with an ID that is not this node's and not repeated, not %q", spec)
		}
		a, err := ParseAddress(where, "--peer "+name)
		if err != nil {
			return Node{}, err
		}
		n.Peers[name] = a
	}
	if n.ClusterKeyFile == "" && !n.NoClusterKey {
		return Node{}, errors.New("--cluster-key-file is required: without a key any host that reaches the peer port can send frames (use --no-cluster-key for a test)")
	}
	var err error
	if n.PeerListen, err = ParseAddress(peerListen, "--peer-listen"); err != nil {
		return Node{}, err
	}
	if n.DNS, err = ParseAddress(dns, "--dns"); err != nil {
		return Node{}, err
	}
	if n.Admin, err = ParseAddress(admin, "--admin"); err != nil {
		return Node{}, err
	}
	if n.Raft, err = pairs(raftOpts, "--raft", RaftFields); err != nil {
		return Node{}, err
	}
	if n.NodeOptions, err = pairs(nodeOpts, "--node-option", NodeOptions); err != nil {
		return Node{}, err
	}
	if n.FileOptions, err = pairs(fileOpts, "--file-option", FileOptions); err != nil {
		return Node{}, err
	}
	switch {
	case n.Faults && control == "":
		return Node{}, errors.New("--faults needs --control: a node that takes fault commands must have a way to receive them")
	case control != "" && !n.Faults:
		return Node{}, errors.New("--control is for a node started with --faults")
	case control != "" && n.ControlToken == "":
		return Node{}, errors.New("--control needs --control-token-file")
	}
	if control != "" {
		a, err := ParseAddress(control, "--control")
		if err != nil {
			return Node{}, err
		}
		n.Control = &a
	}
	return n, nil
}
