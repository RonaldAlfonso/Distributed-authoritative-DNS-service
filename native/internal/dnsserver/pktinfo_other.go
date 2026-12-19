//go:build !linux

package dnsserver

// Without IP_PKTINFO a socket bound to every address replies from the address the kernel picks, and Pktinfo is false.

import "net"

var oobSize = 0

func enablePktinfo(*net.UDPConn, bool) bool { return false }

func replySource([]byte, bool) []byte { return nil }
