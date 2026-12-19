package store

// The Store that keeps the formats in files, and Recover, which reads them back when a node starts. Port of the second part of
// src/p18/core/store.py.

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"p18/internal/canonical"
	"p18/internal/ports"
	"p18/internal/raft"
)

const (
	HardStatePath  = "hardstate"
	LogDir         = "log/"
	SegmentSize    = 8 * 1024 * 1024 // a segment that reaches this size is closed (DS-03 6.2)
	SnapshotDir    = "snapshots/"
	SnapshotsKept  = 2 // DS-03 6.4
	HintPath       = "hint"
	MetaPath       = "meta"
	indexDigits    = 20
	segmentSuffix  = ".seg"
	snapshotSuffix = ".snap"
)

// SegmentPath is the file of the segment whose first entry is first. The fixed width keeps names in index order.
func SegmentPath(first uint64) string { return fmt.Sprintf("%s%020d%s", LogDir, first, segmentSuffix) }

func SnapshotPath(index uint64) string {
	return fmt.Sprintf("%s%020d%s", SnapshotDir, index, snapshotSuffix)
}

// indexIn reads the index in a name of the form dir + 20 digits + suffix.
func indexIn(path, dir, suffix string) (uint64, bool) {
	digits, ok := strings.CutPrefix(path, dir)
	if !ok {
		return 0, false
	}
	digits, ok = strings.CutSuffix(digits, suffix)
	if !ok || len(digits) != indexDigits {
		return 0, false
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	return n, err == nil
}

// SnapshotIndexes is the indexes of the snapshot files, in order. Other names, such as .tmp files, are left out.
func SnapshotIndexes(files ports.FileStore) ([]uint64, error) {
	paths, err := files.List(SnapshotDir)
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, path := range paths {
		if index, ok := indexIn(path, SnapshotDir, snapshotSuffix); ok {
			out = append(out, index)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

type segment struct {
	first  uint64 // index of its first entry, the number in its name
	path   string
	starts []int64 // offset of the record of each entry
	size   int64   // bytes in the file
}

func (s *segment) last() uint64 { return s.first + uint64(len(s.starts)) - 1 }

// Store keeps the term, the vote and the log of Raft in files: it implements ports.RaftStorage[raft.Entry].
//
// hardstate holds one record {"term", "voted_for"}. The log is a list of segments, log/<index of the first entry>.seg, each a sequence
// of entry records (DS-03 6.1, 6.2).
//
// Every call is durable when it returns (DS-03 6.3). Two rules keep a crash in the middle of a call from leaving a gap in the indexes,
// which recovery would take for damage and stop the node: when a cut drops whole segments, they are removed from the last one backwards;
// and a segment is flushed before anything is written to the next one.
//
// The snapshots, the hint and meta are written by the node through this store too. Recover reads all the files back and builds it.
type Store struct {
	files       ports.FileStore
	segments    []*segment
	segmentSize int64
	base        uint64 // the last entry a snapshot holds and the log does not: the first entry the log holds is base + 1
	meta        *Meta
}

// Store is the storage port of Raft.
var _ ports.RaftStorage[raft.Entry] = (*Store)(nil)

// Meta is whose files these are, as they are on disk now.
func (s *Store) Meta() Meta { return *s.meta }

// UpdateMeta rewrites meta with joining and boot changed. It is an atomic replace, durable when it returns.
func (s *Store) UpdateMeta(joining bool, bootMs uint64) error {
	updated := *s.meta
	updated.Joining, updated.BootMs = joining, bootMs
	data, err := EncodeMeta(updated)
	if err != nil {
		return err
	}
	if err := s.files.Replace(MetaPath, data); err != nil {
		return err
	}
	s.meta = &updated
	return nil
}

func (s *Store) LastIndex() uint64 {
	if len(s.segments) == 0 {
		return s.base
	}
	return s.segments[len(s.segments)-1].last()
}

// SaveHardState replaces the term and the vote; an empty vote is none.
func (s *Store) SaveHardState(term uint64, votedFor string) error {
	var vote any
	if votedFor != "" {
		vote = votedFor
	}
	payload, err := canonical.Encode(map[string]any{"term": term, "voted_for": vote})
	if err != nil {
		return err
	}
	return s.files.Replace(HardStatePath, framed(payload))
}

// ReplaceLogSuffix replaces the entries from fromIndex on with entries.
func (s *Store) ReplaceLogSuffix(fromIndex uint64, entries []raft.Entry) error {
	last := s.LastIndex()
	if fromIndex < s.base+1 || fromIndex > last+1 {
		return fmt.Errorf("cannot write from entry %d: the log holds entries %d to %d", fromIndex, s.base+1, last)
	}
	// Encode everything before touching a file, so that a bad entry changes nothing.
	records := make([][]byte, len(entries))
	for k, e := range entries {
		payload, serr := EncodeEntry(fromIndex+uint64(k), e)
		if serr != nil {
			return serr
		}
		record, serr := EncodeRecord(payload)
		if serr != nil {
			return serr
		}
		records[k] = record
	}
	var pending *segment // the segment not yet flushed
	if fromIndex <= last {
		var err error
		if pending, err = s.cut(fromIndex); err != nil {
			return err
		}
	}
	for k, record := range records {
		var current *segment
		if len(s.segments) > 0 {
			current = s.segments[len(s.segments)-1]
		}
		if current == nil || current.size >= s.segmentSize {
			if pending != nil {
				if err := s.files.Flush(pending.path); err != nil { // durable before the next segment exists
					return err
				}
			}
			first := fromIndex + uint64(k)
			current = &segment{first: first, path: SegmentPath(first)}
			s.segments = append(s.segments, current)
		}
		if err := s.files.Append(current.path, record); err != nil {
			return err
		}
		current.starts = append(current.starts, current.size)
		current.size += int64(len(record))
		pending = current
	}
	if pending != nil {
		return s.files.Flush(pending.path) // one flush for the whole batch
	}
	return nil
}

// SaveSnapshot writes a snapshot, then deletes the older ones beyond the latest SnapshotsKept. Replace writes a .tmp file, flushes it,
// renames it and flushes the directory, so a crash leaves the old snapshot or the new one. The older files are deleted only after that.
func (s *Store) SaveSnapshot(snap Snapshot) error {
	data, serr := EncodeSnapshot(snap)
	if serr != nil {
		return serr
	}
	return s.SaveSnapshotBytes(snap.Index, data)
}

// SaveSnapshotBytes is SaveSnapshot for a snapshot already encoded (EncodeSnapshot): the encoding is the work that grows with the state,
// so a node does it elsewhere and brings the bytes here, where the files are written by the one owner of the store.
func (s *Store) SaveSnapshotBytes(index uint64, data []byte) error {
	existing, err := SnapshotIndexes(s.files)
	if err != nil {
		return err
	}
	if len(existing) > 0 && index < existing[len(existing)-1] {
		return fmt.Errorf("snapshot at %d is older than the one at %d", index, existing[len(existing)-1])
	}
	if err := s.files.Replace(SnapshotPath(index), data); err != nil {
		return err
	}
	all := append([]uint64{}, existing...)
	if len(all) == 0 || all[len(all)-1] != index {
		all = append(all, index)
	}
	kept := map[uint64]bool{}
	for _, i := range all[max(0, len(all)-SnapshotsKept):] {
		kept[i] = true
	}
	for _, old := range existing {
		if !kept[old] {
			if err := s.files.Remove(SnapshotPath(old)); err != nil {
				return err
			}
		}
	}
	return nil
}

// SnapshotFile is the bytes of the snapshot file at index as they are on disk (what the leader sends in chunks); ok is false if missing.
func (s *Store) SnapshotFile(index uint64) ([]byte, bool, error) {
	return s.files.Read(SnapshotPath(index))
}

// SnapshotIndexes is the indexes of the snapshot files, oldest first.
func (s *Store) SnapshotIndexes() ([]uint64, error) { return SnapshotIndexes(s.files) }

// Compact removes the whole segments that hold only entries before keepFrom (DS-03 6.4), oldest first so that what remains has no gap.
// The segment that holds keepFrom, and every later one, stays. It returns how many segments were removed. The caller has written a
// snapshot at or after keepFrom first, because recovery without one stops (damaged_snapshot).
func (s *Store) Compact(keepFrom uint64) (int, error) {
	removed := 0
	for len(s.segments) > 1 && s.segments[0].last() < keepFrom {
		if err := s.files.Remove(s.segments[0].path); err != nil {
			return removed, err
		}
		s.segments = s.segments[1:]
		removed++
	}
	if removed > 0 {
		s.base = s.segments[0].first - 1
	}
	return removed, nil
}

// InstallSnapshot takes a snapshot received from the leader as the whole state of the node: it writes it, then removes the log, which is
// behind it or does not agree with it. The snapshot is durable before anything is removed, so a crash in between leaves a snapshot ahead
// of a log that Recover knows to drop.
func (s *Store) InstallSnapshot(snap Snapshot) error {
	if err := s.SaveSnapshot(snap); err != nil {
		return err
	}
	for len(s.segments) > 0 { // newest first: a crash in between leaves a log that still has no gap
		last := s.segments[len(s.segments)-1]
		if err := s.files.Remove(last.path); err != nil {
			return err
		}
		s.segments = s.segments[:len(s.segments)-1]
	}
	s.base = snap.Index
	return nil
}

// SaveHint replaces the hint. The node calls it at most once per second while it is fresh, and when it stops being fresh (DS-03 6.3).
func (s *Store) SaveHint(h Hint) error {
	if h.LastCurrentMs > canonical.IntMax || h.Commit > canonical.IntMax {
		return fmt.Errorf("the hint holds integers from 0")
	}
	payload := canonical.MustEncode(map[string]any{"last_current_ms": h.LastCurrentMs, "commit": h.Commit})
	return s.files.Replace(HintPath, framed(payload))
}

// cut drops the entries from fromIndex on. It returns the segment that was truncated, if any.
func (s *Store) cut(fromIndex uint64) (*segment, error) {
	for len(s.segments) > 0 && s.segments[len(s.segments)-1].first >= fromIndex {
		last := s.segments[len(s.segments)-1]
		if err := s.files.Remove(last.path); err != nil { // the last one first: never a gap
			return nil, err
		}
		s.segments = s.segments[:len(s.segments)-1]
	}
	if len(s.segments) == 0 || s.segments[len(s.segments)-1].last() < fromIndex {
		return nil, nil
	}
	seg := s.segments[len(s.segments)-1]
	keep := fromIndex - seg.first
	seg.size = seg.starts[keep]
	seg.starts = seg.starts[:keep]
	if err := s.files.Truncate(seg.path, seg.size); err != nil {
		return nil, err
	}
	return seg, nil
}

// Recovered is what a node reads back when it starts (DS-03 6.5). The node loads Snapshot (or starts from an empty state), applies the
// entries of Restored.Log after it up to Restored.Applied, and passes Restored to Raft.
type Recovered struct {
	Store            *Store
	Restored         raft.Restored // the term, the vote, the log after its base, and the index the state will hold
	Snapshot         *Snapshot     // the newest good snapshot that matches the log
	LastCurrentMs    uint64        // when HasLastCurrent; otherwise unknown and the node starts Expired
	HasLastCurrentMs bool
	Notes            []string // what recovery repaired or skipped, for the node to log
}

// Recover reads back everything a node keeps, as DS-03 6.5 says, or says why it must not start: a *Error is a refusal, any other error
// a failure of the disk.
//
// Every check comes before any repair, so a node that stops leaves its files exactly as they were, for an operator to look at. The
// repairs are deleting the .tmp files a crash left, cutting a torn tail off the last segment, and writing meta for a new node.
//
// joining is for a node with no files: it is written into its meta. A node that has files reads its own meta and ignores the argument.
func Recover(files ports.FileStore, meta Meta, segmentSize int64, joining bool) (*Recovered, error) {
	if _, err := EncodeMeta(meta); err != nil { // a bad name in the configuration fails before any file is touched
		return nil, err
	}
	paths, err := files.List("")
	if err != nil {
		return nil, err
	}
	var leftovers, kept []string
	for _, p := range paths {
		if strings.HasSuffix(p, ports.TmpSuffix) {
			leftovers = append(leftovers, p)
		} else {
			kept = append(kept, p)
		}
	}
	newNode := len(kept) == 0

	found := Meta{meta.Node, meta.Group, joining, 0}
	if !newNode {
		data, ok, err := files.Read(MetaPath)
		if err != nil {
			return nil, err
		}
		if found, err = checkMeta(data, ok, meta); err != nil {
			return nil, err
		}
	}
	var logPaths []string
	for _, p := range kept {
		if strings.HasPrefix(p, LogDir) {
			logPaths = append(logPaths, p)
		}
	}
	snapshots, err := SnapshotIndexes(files)
	if err != nil {
		return nil, err
	}
	hardData, hardOK, err := files.Read(HardStatePath)
	if err != nil {
		return nil, err
	}
	term, votedFor, err := readHardState(hardData, hardOK, len(logPaths) > 0 || len(snapshots) > 0)
	if err != nil {
		return nil, err
	}
	segments, entries, torn, err := readLog(files, logPaths)
	if err != nil {
		return nil, err
	}
	var base uint64
	if len(segments) > 0 {
		base = segments[0].first - 1 // the log starts after the entries a snapshot holds
	}

	// The newest snapshot that is whole and matches the log. A log that does not start at entry 1 needs one.
	var notes []string
	var snapshot *Snapshot
	conflict := false
	for k := len(snapshots) - 1; k >= 0; k-- {
		index := snapshots[k]
		data, _, err := files.Read(SnapshotPath(index))
		if err != nil {
			return nil, err
		}
		decoded, serr := DecodeSnapshot(data)
		var problem string
		if serr != nil {
			problem = serr.Error()
		} else {
			problem = mismatch(decoded, index, entries, base)
		}
		if problem == "" {
			snapshot = &decoded
			break
		}
		if serr == nil && conflicts(decoded, index, entries, base) {
			// A whole snapshot inside the log with another term at its entry: an installation from the leader that a crash cut.
			snapshot, conflict = &decoded, true
			notes = append(notes, fmt.Sprintf("%s disagrees with the log (%s): an installation was interrupted", SnapshotPath(index), problem))
			break
		}
		notes = append(notes, fmt.Sprintf("skipped %s: %s", SnapshotPath(index), problem))
	}
	if base > 0 && snapshot == nil {
		return nil, serr("damaged_snapshot", "the log starts at entry %d and no snapshot is whole and agrees with it", base+1)
	}
	behind := snapshot != nil && len(segments) > 0 && (conflict || snapshot.Index > base+uint64(len(entries))) // the snapshot replaces the whole log
	if behind {
		notes = append(notes, fmt.Sprintf("dropped the log, which ends at entry %d, behind or against the snapshot at %d",
			base+uint64(len(entries)), snapshot.Index))
	}
	if snapshot != nil && (behind || len(segments) == 0) {
		entries, base = nil, snapshot.Index // the snapshot is all the node has: the log starts after it
	}
	restored := raft.Restored{Term: term, VotedFor: votedFor, Base: base}
	if snapshot != nil && snapshot.Index == base {
		restored.BaseTerm, restored.HasBaseTerm = snapshot.Term, true
	}

	hintData, hintOK, err := files.Read(HintPath)
	if err != nil {
		return nil, err
	}
	hint := DecodeHint(hintData, hintOK)
	if hint == nil && hintOK {
		notes = append(notes, "ignored a damaged hint: the node starts Expired")
	}
	var commit uint64
	if hint != nil {
		commit = hint.Commit
	}
	last := base + uint64(len(entries))
	if commit > last {
		// The commit index only covers entries that are on this node's disk, so the log cannot end before the hint: entries this node
		// acknowledged, which may be part of a majority, are gone. It must not start; an operator decides (DS-03 6.5).
		return nil, serr("damaged_log", "the hint says entry %d is committed, but the log ends at entry %d: acknowledged entries are missing",
			commit, last)
	}
	var top uint64
	if len(snapshots) > 0 {
		top = snapshots[len(snapshots)-1]
	}
	if top > last {
		// A snapshot file exists that the log cannot stand in for: the node had applied entries up to there and cannot rebuild them.
		return nil, serr("damaged_snapshot", "the snapshot at entry %d cannot be used and the log ends at entry %d: applied entries are missing",
			top, last)
	}
	applied := min(commit, last)
	if snapshot != nil {
		applied = max(snapshot.Index, applied)
	}

	for _, p := range leftovers {
		if err := files.Remove(p); err != nil {
			return nil, err
		}
		notes = append(notes, fmt.Sprintf("deleted %s, left by a crash in the middle of a replace", p))
	}
	switch {
	case behind:
		for len(segments) > 0 { // newest first, as InstallSnapshot does
			if err := files.Remove(segments[len(segments)-1].path); err != nil {
				return nil, err
			}
			segments = segments[:len(segments)-1]
		}
	case len(segments) > 0 && len(segments[len(segments)-1].starts) == 0:
		lastSeg := segments[len(segments)-1]
		if err := files.Remove(lastSeg.path); err != nil {
			return nil, err
		}
		segments = segments[:len(segments)-1]
		notes = append(notes, fmt.Sprintf("deleted %s: no whole entry reached it", lastSeg.path))
	case torn:
		lastSeg := segments[len(segments)-1]
		if err := files.Truncate(lastSeg.path, lastSeg.size); err != nil {
			return nil, err
		}
		if err := files.Flush(lastSeg.path); err != nil {
			return nil, err
		}
		notes = append(notes, fmt.Sprintf("cut a torn tail off %s at offset %d", lastSeg.path, lastSeg.size))
	}
	if newNode {
		data, _ := EncodeMeta(found)
		if err := files.Replace(MetaPath, data); err != nil {
			return nil, err
		}
	}
	restored.Log, restored.Applied = entries, applied
	out := &Recovered{
		Store:    &Store{files: files, segments: segments, segmentSize: segmentSize, base: base, meta: &found},
		Restored: restored, Snapshot: snapshot, Notes: notes,
	}
	if hint != nil {
		out.LastCurrentMs, out.HasLastCurrentMs = hint.LastCurrentMs, true
	}
	return out, nil
}

// checkMeta is the meta on disk, or why the node must not start on these files. Only the node and the group are compared with the
// configuration.
func checkMeta(data []byte, ok bool, meta Meta) (Meta, error) {
	if !ok {
		return Meta{}, &Error{"damaged_meta", "missing while other files exist"}
	}
	found, serr := DecodeMeta(data)
	if serr != nil {
		return Meta{}, serr
	}
	if found.Node != meta.Node || found.Group != meta.Group {
		// Another node's votes must not be inherited: it could vote twice in one term.
		return Meta{}, &Error{"wrong_node", fmt.Sprintf("the files are of node %s in group %s, not of node %s in group %s",
			canonical.Repr(found.Node), canonical.Repr(found.Group), canonical.Repr(meta.Node), canonical.Repr(meta.Group))}
	}
	return found, nil
}

// mismatch is why a whole snapshot cannot be used with this log, or "". The log holds entries base + 1 on. A snapshot ahead of the end of
// the log is fine (the log is behind it), one that ends before the log starts leaves a gap, and one inside the log must agree with the
// entry there.
func mismatch(s Snapshot, index uint64, entries []raft.Entry, base uint64) string {
	if s.Index != index {
		return fmt.Sprintf("it holds the state at entry %d", s.Index)
	}
	if s.Index < base {
		return fmt.Sprintf("the log starts at entry %d, after it", base+1)
	}
	if base < s.Index && s.Index <= base+uint64(len(entries)) && entries[s.Index-base-1].Term != s.Term {
		return fmt.Sprintf("entry %d has term %d in the log, not %d", index, entries[index-base-1].Term, s.Term)
	}
	return ""
}

// conflicts is true for a whole snapshot that sits inside the log and disagrees with the entry there.
func conflicts(s Snapshot, index uint64, entries []raft.Entry, base uint64) bool {
	return s.Index == index && base < index && index <= base+uint64(len(entries)) && entries[index-base-1].Term != s.Term
}

func readHardState(data []byte, ok, hasData bool) (uint64, string, error) {
	if !ok {
		if hasData { // a node writes entries and snapshots only after it saved a term
			return 0, "", &Error{"damaged_hardstate", "missing while a log or a snapshot exists"}
		}
		return 0, "", nil // a new node
	}
	obj, _ := singleRecord(data, true).(map[string]any)
	bad := &Error{"damaged_hardstate", "not one record with a term and a vote"}
	if obj == nil || !keysAre(obj, "term", "voted_for") {
		return 0, "", bad
	}
	term, okT := nonNegative(obj["term"])
	vote, okV := obj["voted_for"].(string)
	if !okT || !(okV || obj["voted_for"] == nil) {
		return 0, "", bad
	}
	return term, vote, nil
}

// readLog reads the segments, the entries, and whether the last segment has a torn tail.
func readLog(files ports.FileStore, paths []string) ([]*segment, []raft.Entry, bool, error) {
	var segments []*segment
	var entries []raft.Entry
	firstIndex := uint64(1)
	torn := false
	for position, path := range paths {
		named, ok := indexIn(path, LogDir, segmentSuffix)
		if !ok {
			return nil, nil, false, serr("damaged_log", "unexpected file %s", path)
		}
		if position == 0 {
			firstIndex = named // a log that was compacted starts after entry 1
			if firstIndex < 1 {
				return nil, nil, false, serr("damaged_log", "%s names an entry before 1", path)
			}
		}
		expected := firstIndex + uint64(len(entries))
		if named != expected {
			return nil, nil, false, serr("damaged_log", "%s where the segment of entry %d was expected", path, expected)
		}
		data, _, err := files.Read(path) // it was listed just before
		if err != nil {
			return nil, nil, false, err
		}
		scan := ReadRecords(data)
		isLast := position == len(paths)-1
		if scan.Tail == Damaged || (scan.Tail == Torn && !isLast) {
			return nil, nil, false, serr("damaged_log", "%s: bad record at offset %d", path, scan.End)
		}
		if len(scan.Records) == 0 && !isLast {
			return nil, nil, false, serr("damaged_log", "%s is empty and is not the last segment", path)
		}
		starts := make([]int64, len(scan.Records))
		for k, record := range scan.Records {
			index, entry, derr := DecodeEntry(record.Payload)
			if derr != nil {
				return nil, nil, false, serr("damaged_log", "%s at offset %d: %s", path, record.Offset, derr.Detail)
			}
			if index != firstIndex+uint64(len(entries)) {
				return nil, nil, false, serr("damaged_log", "%s at offset %d: entry %d where %d was expected", path, record.Offset, index,
					firstIndex+uint64(len(entries)))
			}
			entries = append(entries, entry)
			starts[k] = record.Offset
		}
		segments = append(segments, &segment{expected, path, starts, scan.End})
		torn = scan.Tail == Torn
	}
	return segments, entries, torn, nil
}
