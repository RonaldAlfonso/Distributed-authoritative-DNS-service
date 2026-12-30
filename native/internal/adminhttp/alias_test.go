package adminhttp

import (
	"net"
	"testing"
)

// requireLoopbackAlias skips a test that sends from or listens on 127.0.0.2. On Linux the whole of 127.0.0.0/8 is the loopback; macOS has
// only 127.0.0.1 unless an alias is added (sudo ifconfig lo0 alias 127.0.0.2).
func requireLoopbackAlias(t *testing.T) {
	t.Helper()
	probe, err := net.ListenPacket("udp4", "127.0.0.2:0")
	if err != nil {
		t.Skip("127.0.0.2 is not a loopback address of this machine (on macOS: sudo ifconfig lo0 alias 127.0.0.2)")
	}
	probe.Close()
}
