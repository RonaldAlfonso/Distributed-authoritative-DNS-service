package adminhttp

// The audit file written by the administrative endpoint (A4; DS-03 8.5; test plan SEC-01, SEC-02, SEC-04, SEC-06). Port of
// tests/test_audit_log.py, for the writer alone: on an in-memory disk that knows what a power cut keeps, and on a real disk. The tests of
// that file that need a group of nodes wait for the runtime.

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"p18/internal/admin"
	"p18/internal/fsstore"
	"p18/internal/memfs"
	"p18/internal/ports"
)

func readEntry(number int64) admin.AuditEntry {
	principal := "admin"
	return admin.AuditEntry{TimeMs: number, Node: "n0", Remote: "127.0.0.1", Method: "GET", Path: "/v1/status", Status: 200, Outcome: "read",
		Principal: &principal}
}

// writeEntry is a request that changed something: its record must be durable before the answer.
func writeEntry(number int64) admin.AuditEntry {
	principal, opID, kind, zone := "admin", fmt.Sprintf("w-%d", number), "put_rrset", "example.com."
	version := uint64(number)
	return admin.AuditEntry{TimeMs: number, Node: "n0", Remote: "127.0.0.1", Method: "POST", Path: "/v1/ops", Status: 200, Outcome: "accepted",
		Principal: &principal, OpID: &opID, Kind: &kind, Zone: &zone, Version: &version, Index: &version}
}

func fileOf(t testing.TB, files ports.FileStore) []byte {
	t.Helper()
	data, _, err := files.Read(AuditPath)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func auditRecords(t testing.TB, files ports.FileStore) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimRight(string(fileOf(t, files)), "\n"), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		out = append(out, record)
	}
	return out
}

func wholeChain(t testing.TB, files ports.FileStore, records int) {
	t.Helper()
	if report := admin.CheckChain(fileOf(t, files)); report != (admin.AuditReport{Records: records}) {
		t.Fatalf("chain: %+v, want %d whole records", report, records)
	}
}

func openLog(t testing.TB, files ports.FileStore, clock func() time.Time) *AuditLog {
	t.Helper()
	log, err := OpenAuditLog(files, "n0", clock)
	if err != nil {
		t.Fatal(err)
	}
	return log
}

func mustWrite(t testing.TB, log *AuditLog, entry admin.AuditEntry, durable bool) uint64 {
	t.Helper()
	seq, err := log.Write(entry, durable)
	if err != nil {
		t.Fatal(err)
	}
	return seq
}

// calls is an in-memory disk that remembers the order of the calls, and can fail them.
type calls struct {
	*memfs.Files
	mu                                 sync.Mutex
	log                                []string
	slow                               bool
	failFlush, cutAppend, failTruncate bool
	reads, tails                       []string
	tailSize                           int64
	failRead                           bool
}

func newCalls() *calls { return &calls{Files: memfs.New()} }

func (c *calls) Append(path string, data []byte) error {
	c.mu.Lock()
	c.log = append(c.log, "append")
	c.mu.Unlock()
	if c.slow {
		time.Sleep(time.Millisecond) // lets other goroutines run in the middle of every append, as a real disk would
	}
	if c.cutAppend {
		c.cutAppend = false
		_ = c.Files.Append(path, data[:len(data)/2])
		return errors.New("no space left on device")
	}
	return c.Files.Append(path, data)
}

func (c *calls) Flush(path string) error {
	c.log = append(c.log, "flush")
	if c.failFlush {
		c.failFlush = false
		return errors.New("no space left on device")
	}
	return c.Files.Flush(path)
}

func (c *calls) Truncate(path string, size int64) error {
	if c.failTruncate {
		return errors.New("input/output error")
	}
	return c.Files.Truncate(path, size)
}

func (c *calls) Read(path string) ([]byte, bool, error) {
	c.reads = append(c.reads, path)
	if c.failRead {
		return nil, false, errors.New("the whole file was read")
	}
	return c.Files.Read(path)
}

func (c *calls) ReadTail(path string, size int64) (int64, []byte, bool, error) {
	c.tails = append(c.tails, path)
	c.tailSize = size
	return c.Files.ReadTail(path, size)
}

func (c *calls) flushes() int {
	count := 0
	for _, call := range c.log {
		if call == "flush" {
			count++
		}
	}
	return count
}

// noTail is a FileStore of the port alone: no ReadTail.
type noTail struct{ ports.FileStore }

func TestAuditRecordsAreChainedAndNumbered(t *testing.T) {
	files := memfs.New()
	log := openLog(t, files, nil)
	var seqs []uint64
	for i := int64(1); i <= 3; i++ {
		seqs = append(seqs, mustWrite(t, log, readEntry(i), true))
	}
	if !slices.Equal(seqs, []uint64{1, 2, 3}) {
		t.Fatal(seqs)
	}
	wholeChain(t, files, 3)
}

func TestAuditARecordIsFlushedBeforeWriteReturns(t *testing.T) {
	files := newCalls()
	mustWrite(t, openLog(t, files, nil), readEntry(1), true)
	if !slices.Equal(files.log, []string{"append", "flush"}) {
		t.Fatal(files.log)
	}
}

func TestAuditAPowerCutAfterAWriteKeepsItsRecord(t *testing.T) {
	files := memfs.New()
	mustWrite(t, openLog(t, files, nil), readEntry(1), true)
	files.Crash(nil) // every byte that was not flushed is lost
	if got := len(auditRecords(t, files)); got != 1 {
		t.Fatal(got)
	}
}

func TestAuditAReopenedFileGoesOnWithTheChain(t *testing.T) {
	files := memfs.New()
	mustWrite(t, openLog(t, files, nil), readEntry(1), true)
	again := openLog(t, files, nil)
	if notes, seq := again.Notes(), mustWrite(t, again, readEntry(2), true); len(notes) != 0 || seq != 2 {
		t.Fatal(notes, seq)
	}
	wholeChain(t, files, 2)
}

func TestAuditATornLastLineIsCutWhenTheFileIsOpened(t *testing.T) {
	files := memfs.New()
	mustWrite(t, openLog(t, files, nil), readEntry(1), true)
	whole := len(fileOf(t, files))
	_ = files.Append(AuditPath, []byte(`{"code":null,"ind`)) // a write cut short by a crash
	_ = files.Flush(AuditPath)
	reopened := openLog(t, files, nil)
	want := fmt.Sprintf("cut a torn last line off audit.log at offset %d", whole)
	if notes := reopened.Notes(); !slices.Equal(notes, []string{want}) {
		t.Fatal(notes)
	}
	if got := len(fileOf(t, files)); got != whole {
		t.Fatal(got, whole)
	}
	mustWrite(t, reopened, readEntry(2), true)
	wholeChain(t, files, 2)
}

func TestAuditTheCutIsFlushedSoAPowerCutCannotUndoIt(t *testing.T) {
	files := memfs.New()
	mustWrite(t, openLog(t, files, nil), readEntry(1), true)
	_ = files.Append(AuditPath, []byte(`{"torn`))
	_ = files.Flush(AuditPath)
	openLog(t, files, nil)
	files.Crash(nil)
	if admin.CheckChain(fileOf(t, files)).Torn {
		t.Fatal("the torn line came back")
	}
}

func TestAuditWritesFromManyGoroutinesMakeOneUnbrokenChain(t *testing.T) {
	// The endpoint answers on several goroutines; each record must take the next seq and the hash before it.
	files := newCalls()
	files.slow = true
	log := openLog(t, files, nil)
	var group sync.WaitGroup
	for g := 0; g < 6; g++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := 0; i < 10; i++ {
				if _, err := log.Write(readEntry(1), true); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	group.Wait()
	wholeChain(t, files, 60)
}

// --- the lazy flush -----------------------------------------------------------------------------------------------------------------

type lazy struct {
	files *calls
	now   time.Time
	log   *AuditLog
}

func newLazy(t *testing.T) *lazy {
	l := &lazy{files: newCalls(), now: time.Unix(100, 0)}
	l.log = openLog(t, l.files, func() time.Time { return l.now })
	return l
}

func TestAuditARecordThatMustBeDurableIsFlushedAndAReadIsNot(t *testing.T) {
	l := newLazy(t)
	mustWrite(t, l.log, writeEntry(1), true)
	mustWrite(t, l.log, readEntry(2), false)
	mustWrite(t, l.log, readEntry(3), false)
	mustWrite(t, l.log, writeEntry(4), true)
	if want := []string{"append", "flush", "append", "append", "append", "flush"}; !slices.Equal(l.files.log, want) {
		t.Fatal(l.files.log) // one flush for each write, none for the reads
	}
}

func TestAuditReadsAreLostByAPowerCutUntilSomethingFlushesThem(t *testing.T) {
	l := newLazy(t)
	for i := int64(0); i < 3; i++ {
		mustWrite(t, l.log, readEntry(i), false)
	}
	if got := len(auditRecords(t, l.files)); got != 3 { // the file has them: a process that is killed loses nothing
		t.Fatal(got)
	}
	l.files.Crash(nil)
	if got := len(auditRecords(t, l.files)); got != 0 {
		t.Fatal(got)
	}
}

func TestAuditFlushMakesThemDurableAndASecondFlushDoesNothing(t *testing.T) {
	l := newLazy(t)
	for i := int64(0); i < 3; i++ {
		mustWrite(t, l.log, readEntry(i), false)
	}
	if l.log.Flush() != nil || l.log.Flush() != nil {
		t.Fatal("flush failed")
	}
	if got := l.files.flushes(); got != 1 {
		t.Fatal(got)
	}
	l.files.Crash(nil)
	wholeChain(t, l.files, 3)
}

func TestAuditAWriteThatMustBeDurableMakesTheReadsBeforeItDurable(t *testing.T) {
	l := newLazy(t)
	for i := int64(0); i < 3; i++ {
		mustWrite(t, l.log, readEntry(i), false)
	}
	mustWrite(t, l.log, writeEntry(4), true)
	l.files.Crash(nil)
	wholeChain(t, l.files, 4)
}

func TestAuditAWriteOfAnyRecordAfterASecondFlushesWhatIsOverdueWithNoTimer(t *testing.T) {
	l := newLazy(t)
	start := l.now
	mustWrite(t, l.log, readEntry(1), false) // the oldest record that is not flushed, at 100.0
	l.now = start.Add(900 * time.Millisecond)
	mustWrite(t, l.log, readEntry(2), false)
	if got := l.files.flushes(); got != 0 {
		t.Fatal(got)
	}
	l.now = start.Add(time.Second)
	mustWrite(t, l.log, readEntry(3), false) // a second since the first: this write flushes all three
	if got := l.files.flushes(); got != 1 {
		t.Fatal(got)
	}
	l.files.Crash(nil)
	wholeChain(t, l.files, 3)
	l.now = start.Add(1500 * time.Millisecond)
	mustWrite(t, l.log, readEntry(4), false) // the clock starts again from this one
	l.now = start.Add(2400 * time.Millisecond)
	mustWrite(t, l.log, readEntry(5), false)
	if got := l.files.flushes(); got != 1 {
		t.Fatal(got)
	}
}

func TestAuditANodeWithNoRequestsHasNothingToFlush(t *testing.T) {
	l := newLazy(t)
	mustWrite(t, l.log, readEntry(1), false)
	l.now = l.now.Add(time.Minute)
	time.Sleep(50 * time.Millisecond)
	if got := l.files.flushes(); got != 0 { // nothing flushes until another write or Flush: there is no timer
		t.Fatal(got)
	}
}

func TestAuditAFailedReadAppendLeavesTheChainWhole(t *testing.T) {
	files := newCalls()
	log := openLog(t, files, nil)
	mustWrite(t, log, readEntry(1), false)
	files.cutAppend = true
	if _, err := log.Write(readEntry(2), false); err == nil {
		t.Fatal("the append was cut short and the write did not fail")
	}
	mustWrite(t, log, readEntry(3), false)
	wholeChain(t, files, 2)
}

// --- a write that fails -------------------------------------------------------------------------------------------------------------

// A write that fails must leave the chain as it was, so that the file stays one audit_check can judge: a full disk is not tampering.

func TestAuditAFlushThatFailsLeavesNoTraceInTheChain(t *testing.T) {
	files := newCalls()
	log := openLog(t, files, nil)
	mustWrite(t, log, readEntry(1), true)
	files.failFlush = true
	if _, err := log.Write(readEntry(2), true); err == nil {
		t.Fatal("the flush failed and the write did not")
	}
	mustWrite(t, log, readEntry(3), true)
	var seqs, times []float64
	for _, record := range auditRecords(t, files) {
		seqs, times = append(seqs, record["seq"].(float64)), append(times, record["time_ms"].(float64))
	}
	if !slices.Equal(seqs, []float64{1, 2}) || !slices.Equal(times, []float64{1, 3}) {
		t.Fatal(seqs, times)
	}
	wholeChain(t, files, 2)
}

func TestAuditAnAppendCutShortDoesNotSwallowTheNextRecord(t *testing.T) {
	files := newCalls()
	log := openLog(t, files, nil)
	mustWrite(t, log, readEntry(1), true)
	files.cutAppend = true
	if _, err := log.Write(readEntry(2), true); err == nil {
		t.Fatal("the append was cut short and the write did not fail")
	}
	mustWrite(t, log, readEntry(3), true)
	wholeChain(t, files, 2)
}

func TestAuditWhenTheFileCannotBePutBackNothingMoreIsWritten(t *testing.T) {
	files := newCalls()
	log := openLog(t, files, nil)
	mustWrite(t, log, readEntry(1), true)
	files.failFlush, files.failTruncate = true, true
	if _, err := log.Write(readEntry(2), true); err == nil {
		t.Fatal("the write did not fail")
	}
	files.failTruncate = false
	if _, err := log.Write(readEntry(3), true); !errors.Is(err, errAuditBroken) {
		t.Fatal(err) // an answer without its record is never sent
	}
	if log.Flush() != nil {
		t.Fatal("a broken file is not flushed")
	}
}

func TestAuditAnEntryTheEndpointShouldNeverMakeIsRefusedAndWritesNothing(t *testing.T) {
	files := newCalls()
	log := openLog(t, files, nil)
	bad := readEntry(1)
	bad.Outcome = "maybe"
	if _, err := log.Write(bad, true); err == nil {
		t.Fatal("an unknown outcome was written")
	}
	if len(files.log) != 0 || mustWrite(t, log, readEntry(2), true) != 1 {
		t.Fatal(files.log)
	}
}

// --- opening from the end of the file -----------------------------------------------------------------------------------------------

const bigRecords = 600 // about 190 KB, three times the part of the file that is read at start

func bigFile(t *testing.T) *calls {
	files := newCalls()
	log := openLog(t, files, nil)
	for i := int64(0); i < bigRecords; i++ {
		mustWrite(t, log, readEntry(i), false)
	}
	if err := log.Flush(); err != nil {
		t.Fatal(err)
	}
	files.reads, files.tails = nil, nil
	return files
}

func logState(log *AuditLog) string { return fmt.Sprintf("%d %s %d", log.seq, log.prev, log.size) }

func TestAuditTheFileOfTheTestIsLargerThanTheTail(t *testing.T) {
	if got := len(fileOf(t, bigFile(t))); got <= 2*auditTailBytes {
		t.Fatal(got)
	}
}

func TestAuditABigFileIsOpenedFromItsEndAndTheChainGoesOn(t *testing.T) {
	files := bigFile(t)
	total := len(fileOf(t, files))
	files.reads = nil
	log := openLog(t, files, nil)
	if len(files.reads) != 0 || !slices.Equal(files.tails, []string{AuditPath}) || files.tailSize != auditTailBytes {
		t.Fatal("the whole file was read to find its end", files.reads, files.tails)
	}
	if notes, seq := log.Notes(), mustWrite(t, log, readEntry(9999), true); len(notes) != 0 || seq != bigRecords+1 {
		t.Fatal(notes, seq)
	}
	wholeChain(t, files, bigRecords+1)
	line, _ := admin.EncodeRecord(readEntry(9999), bigRecords+1, strings.Repeat("x", 64))
	if got := len(fileOf(t, files)) - total; got != len(line) {
		t.Fatal(got, len(line))
	}
}

func TestAuditTheSameStateAsReadingEverything(t *testing.T) {
	files := bigFile(t)
	byTail, byAll := openLog(t, files, nil), openLog(t, noTail{files}, nil)
	if logState(byTail) != logState(byAll) || byAll.seq != bigRecords+1 {
		t.Fatal(logState(byTail), logState(byAll))
	}
}

func TestAuditATornLastLineOfABigFileIsCutAtTheRightOffset(t *testing.T) {
	files := bigFile(t)
	whole := len(fileOf(t, files))
	_ = files.Append(AuditPath, []byte(`{"code":null,"ind`))
	_ = files.Flush(AuditPath)
	log := openLog(t, files, nil)
	if notes := log.Notes(); !slices.Equal(notes, []string{fmt.Sprintf("cut a torn last line off audit.log at offset %d", whole)}) {
		t.Fatal(notes)
	}
	if got := len(fileOf(t, files)); got != whole {
		t.Fatal(got, whole)
	}
	mustWrite(t, log, readEntry(9999), true)
	wholeChain(t, files, bigRecords+1)
}

func TestAuditADamagedLastLineIsNumberedByItsPlaceSoTheWholeFileIsRead(t *testing.T) {
	for _, damaged := range []string{"not a record\n", `{"seq":0}` + "\n", `{"seq":-3}` + "\n", `{"seq":true}` + "\n"} {
		t.Run(damaged, func(t *testing.T) { damagedLastLine(t, damaged) })
	}
}

func damagedLastLine(t *testing.T, damaged string) {
	files := bigFile(t)
	_ = files.Append(AuditPath, []byte(damaged))
	_ = files.Flush(AuditPath)
	files.reads = nil
	byTail := openLog(t, files, nil)
	if !slices.Equal(files.reads, []string{AuditPath}) { // the end does not tell the place of the line: the file is read
		t.Fatal(files.reads)
	}
	byAll := openLog(t, noTail{files}, nil)
	if logState(byTail) != logState(byAll) || byAll.seq != bigRecords+2 {
		t.Fatal(logState(byTail), logState(byAll))
	}
}

func TestAuditASmallFileAMissingFileAndADiskWithoutReadTail(t *testing.T) {
	files := newCalls()
	if seq := mustWrite(t, openLog(t, files, nil), readEntry(1), true); seq != 1 { // missing
		t.Fatal(seq)
	}
	if seq := mustWrite(t, openLog(t, files, nil), readEntry(2), true); seq != 2 { // small: the buffer is the whole file
		t.Fatal(seq)
	}
	if seq := mustWrite(t, openLog(t, noTail{files}, nil), readEntry(3), true); seq != 3 { // falls back to Read
		t.Fatal(seq)
	}
	wholeChain(t, files, 3)
}

func TestAuditALineLongerThanTheTailFallsBackToReadingTheFile(t *testing.T) {
	files := newCalls()
	_ = files.Append(AuditPath, []byte(strings.Repeat("x", 100000)+"\n"))
	_ = files.Flush(AuditPath)
	files.reads = nil
	openLog(t, files, nil)
	if !slices.Equal(files.reads, []string{AuditPath}) {
		t.Fatal(files.reads)
	}
}

func TestAuditAFileStoreThatFailsToReadFailsTheOpening(t *testing.T) {
	files := newCalls()
	files.failRead = true
	if _, err := OpenAuditLog(noTail{files}, "n0", nil); err == nil {
		t.Fatal("a node opened an audit file it could not read")
	}
}

// onDisk wraps a real disk: it counts the flushes of the audit file and can refuse to read all of it.
type onDisk struct {
	*fsstore.Store
	flushes  int
	noReadAt bool
}

func (d *onDisk) Flush(path string) error {
	if path == AuditPath {
		d.flushes++
	}
	return d.Store.Flush(path)
}

func (d *onDisk) Read(path string) ([]byte, bool, error) {
	if d.noReadAt {
		return nil, false, errors.New("the whole file was read")
	}
	return d.Store.Read(path)
}

func TestAuditOnARealDiskWritesFlushEveryRecordAndReadsDoNot(t *testing.T) {
	store, err := fsstore.Open(filepath.Join(t.TempDir(), "node"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	disk := &onDisk{Store: store}
	log := openLog(t, disk, nil)
	for i := int64(0); i < 5; i++ {
		mustWrite(t, log, readEntry(i), false)
	}
	if disk.flushes != 0 { // five reads, no flush
		t.Fatal(disk.flushes)
	}
	if err := log.Flush(); err != nil || disk.flushes != 1 {
		t.Fatal(err, disk.flushes)
	}
	for i := int64(0); i < 5; i++ {
		mustWrite(t, log, writeEntry(i), true)
	}
	if disk.flushes != 6 { // five writes, five flushes
		t.Fatal(disk.flushes)
	}
	wholeChain(t, disk, 10)
}

func TestAuditARealDiskDoesNotReadTheWholeFileAtStart(t *testing.T) {
	store, err := fsstore.Open(filepath.Join(t.TempDir(), "node"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	disk := &onDisk{Store: store}
	log := openLog(t, disk, nil)
	for i := int64(0); i < bigRecords; i++ {
		mustWrite(t, log, readEntry(i), false)
	}
	if err := log.Flush(); err != nil {
		t.Fatal(err)
	}
	disk.noReadAt = true
	again := openLog(t, disk, nil)
	if seq := mustWrite(t, again, readEntry(9999), true); seq != bigRecords+1 {
		t.Fatal(seq)
	}
	disk.noReadAt = false
	wholeChain(t, disk, bigRecords+1)
}
