package state

import (
	"testing"

	"p18/internal/ops"
)

// Bytes from the network or the disk never stop a node: an operation, an entry or a snapshot is read or refused.
func FuzzReadOperationEntryAndSnapshot(f *testing.F) {
	f.Add([]byte(`{"kind":"put_rrset","name":"www.example.test.","rdata":["0a000001"],"ttl":60,"type":1,"zone":"example.test."}`))
	f.Add([]byte(`{"at":1,"id":"a","op":{"kind":"delete_zone","zone":"a."},"p":"x"}`))
	f.Add([]byte(`{"dedup":[],"last_applied":0,"version":2,"zones":[]}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if op, err := ops.Decode(data); err == nil {
			if again, err := ops.Decode(ops.Encode(op)); err != nil || !ops.Equal(op, again) {
				t.Fatalf("a normalized operation does not read back: %v", err)
			}
		}
		CommandFromBytes(data)
		if s, err := FromSnapshot(data, Cap, MaxZones); err == nil {
			if _, err := FromSnapshot(s.SnapshotBody(), Cap, MaxZones); err != nil {
				t.Fatalf("a snapshot that was read does not read back: %v", err)
			}
		}
	})
}
