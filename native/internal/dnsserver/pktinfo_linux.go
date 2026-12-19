//go:build linux

package dnsserver

// The reply source of a socket bound to every address, on Linux (R3.11). The kernel tells the address each datagram was sent to
// (IP_PKTINFO, IPV6_RECVPKTINFO), and the reply carries it back as its source in the same kind of control message. Only the standard
// library: the control messages are built by hand, in the layout of struct cmsghdr.

import (
	"encoding/binary"
	"net"
	"syscall"
)

// oobSize holds one control message with the larger of the two packet informations (in6_pktinfo, 20 octets).
var oobSize = syscall.CmsgSpace(32)

// enablePktinfo asks the kernel for the packet information of each datagram. False if it cannot.
func enablePktinfo(conn *net.UDPConn, v6 bool) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	var failed error
	err = raw.Control(func(fd uintptr) {
		if v6 {
			failed = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_RECVPKTINFO, 1)
		} else {
			failed = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, syscall.IP_PKTINFO, 1)
		}
	})
	return err == nil && failed == nil
}

// replySource turns the packet information of a datagram into the control message that makes its reply leave from the address it was
// sent to, or nil.
func replySource(oob []byte, v6 bool) []byte {
	messages, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return nil
	}
	for _, m := range messages {
		if v6 {
			if m.Header.Level == syscall.IPPROTO_IPV6 && m.Header.Type == syscall.IPV6_PKTINFO {
				return controlMessage(syscall.IPPROTO_IPV6, syscall.IPV6_PKTINFO, m.Data) // in6_pktinfo: the address and the interface
			}
			continue
		}
		if m.Header.Level == syscall.IPPROTO_IP && m.Header.Type == syscall.IP_PKTINFO && len(m.Data) >= syscall.SizeofInet4Pktinfo {
			// in_pktinfo is the interface, ipi_spec_dst and ipi_addr (where the datagram was sent). The reply keeps the interface and
			// takes that address as its source, ipi_spec_dst.
			data := make([]byte, syscall.SizeofInet4Pktinfo)
			copy(data[0:4], m.Data[0:4])
			copy(data[4:8], m.Data[8:12])
			return controlMessage(syscall.IPPROTO_IP, syscall.IP_PKTINFO, data)
		}
	}
	return nil
}

// controlMessage is one struct cmsghdr (its length field is as wide as a pointer: 8 octets on 64-bit, 4 on 32-bit), then the data,
// padded as CMSG_SPACE says.
func controlMessage(level, kind int, data []byte) []byte {
	const lengthSize = syscall.SizeofCmsghdr - 8 // the two int32 fields, level and type, follow the length
	out := make([]byte, syscall.CmsgSpace(len(data)))
	length := syscall.CmsgLen(len(data))
	if lengthSize == 8 {
		binary.NativeEndian.PutUint64(out, uint64(length))
	} else {
		binary.NativeEndian.PutUint32(out, uint32(length))
	}
	binary.NativeEndian.PutUint32(out[lengthSize:], uint32(int32(level)))
	binary.NativeEndian.PutUint32(out[lengthSize+4:], uint32(int32(kind)))
	copy(out[syscall.CmsgLen(0):], data)
	return out
}
