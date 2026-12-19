package store

import (
	"testing"

	"p18/internal/memfs"
)

// Bytes read from a disk never stop a node with a panic: every format reads them or refuses them, and so does recovery.
func FuzzTheFormatsAndRecovery(f *testing.F) {
	record, _ := EncodeRecord([]byte(`{"i":1,"k":"noop","t":1}`))
	snap, _ := EncodeSnapshot(Snapshot{3, 1, []byte(`{"zones":[]}`)})
	meta, _ := EncodeMeta(Meta{Node: "n1", Group: "g1"})
	f.Add(record, uint8(0))
	f.Add(snap, uint8(1))
	f.Add(meta, uint8(2))
	f.Fuzz(func(t *testing.T, data []byte, which uint8) {
		scan := ReadRecords(data)
		for _, r := range scan.Records {
			DecodeEntry(r.Payload)
		}
		DecodeSnapshot(data)
		DecodeMeta(data)
		DecodeHint(data, true)
		files := memfs.New()
		meta, _ := EncodeMeta(Meta{Node: "n1", Group: "g1"})
		files.Set(MetaPath, meta)
		files.Set([]string{SegmentPath(1), SnapshotPath(2), HardStatePath, HintPath}[which%4], data)
		Recover(files, Meta{Node: "n1", Group: "g1"}, 100, false)
	})
}
