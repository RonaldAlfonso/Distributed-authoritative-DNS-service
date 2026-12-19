package zone

// The hash of a zone (docs/design/data-persistence-security.md section 5.2). Port of src/p18/core/zonehash.py.
//
// Every node computes the hash of each zone it holds. The leader sends the list of (zone, version, hash) with its heartbeats, and a
// follower compares the zones where its version equals the leader's. A difference means the copies diverged, and the node stops answering
// for that zone (DS-02 4.5). It is SHA-256 over:
//
//	"P18-ZH2"
//	the apex name, wire form, lower case
//	the number of record sets (4 octets)
//	the sum, modulo 2^256, of the digests of the record sets (32 octets)
//
// The sum is a check for bugs and damage between copies that are not adversaries (ADR 0001 5.2 N1), not a defence against someone who
// chooses record sets to collide.

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"

	"p18/internal/dns"
)

var hashMagic = []byte("P18-ZH2")

// Hash is the 32 octets of the hash, in constant time: the zone holds the sum of the digests of its record sets.
func Hash(z *Zone) [32]byte {
	h := sha256.New()
	h.Write(hashMagic)
	h.Write(dns.WireNameLower(z.Apex))
	h.Write(binary.BigEndian.AppendUint32(nil, uint32(z.sets)))
	h.Write(z.sum[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func HashHex(z *Zone) string {
	sum := Hash(z)
	return hex.EncodeToString(sum[:])
}
