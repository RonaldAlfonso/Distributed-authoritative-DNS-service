package state

// The deduplication table (docs/design/data-persistence-security.md section 4.3). Port of src/p18/core/dedup.py.
//
// It maps an operation ID to what happened the first time that ID was applied, so a retry gets the same answer even after a change of
// leader or a restart. It is part of the replicated state: every node holds the same table at the same log index.
//
// It keeps the last Cap operations, by log index, and forgets the oldest when there are more. Only the order of the log decides what is
// kept, so every node forgets the same records and nothing depends on a clock. An earlier rule dropped records by the wall-clock time at
// which the leader received the request; one entry stamped by a clock that was a day ahead made the table forget everything stamped by a
// correct one, and a retry was then applied a second time.
//
// The cap must be larger than the operations that can be applied while an ID is still in use. The leader appends at most 100 operations
// a second with a burst of 1000, and a signature is valid for 600 s, so at most 61 000 operations pass while a copy of a request can
// arrive.

// Cap is how many operation IDs the table keeps.
const Cap = 100_000

// Record is the first outcome of an operation ID.
type Record struct {
	Principal  string
	Digest     string // SHA-256 of the normalized operation, lowercase hexadecimal
	Accepted   bool
	Code       string // "applied" or "no_change" when accepted, else the rejection code
	Version    uint64 // the version of the zone the operation left, if HasVersion
	HasVersion bool
	Index      uint64 // log index of the entry that was applied
}

// Table is the deduplication table. Records are kept in the order they were applied, so by log index.
type Table struct {
	cap     int
	records map[string]Record
	order   []string // order[head:] are the IDs held, oldest first
	head    int
}

func NewTable(cap int) *Table { return &Table{cap: cap, records: map[string]Record{}} }

func (t *Table) Len() int { return len(t.records) }
func (t *Table) Cap() int { return t.cap }

func (t *Table) Get(id string) (Record, bool) {
	r, ok := t.records[id]
	return r, ok
}

// IDRecord is one entry of the table.
type IDRecord struct {
	ID     string
	Record Record
}

// Items are the records in the order they were applied.
func (t *Table) Items() []IDRecord {
	out := make([]IDRecord, 0, len(t.records))
	for _, id := range t.order[t.head:] {
		out = append(out, IDRecord{id, t.records[id]})
	}
	return out
}

// Add remembers an ID. An ID that is already there keeps its first record: Add returns false and changes nothing. Past the cap the
// oldest records are forgotten.
func (t *Table) Add(id string, r Record) bool {
	if _, ok := t.records[id]; ok {
		return false
	}
	t.records[id] = r
	t.order = append(t.order, id)
	for len(t.records) > t.cap {
		delete(t.records, t.order[t.head])
		t.order[t.head] = ""
		t.head++
	}
	if t.head > 1024 && t.head*2 > len(t.order) { // drop the forgotten part of the queue now and then
		t.order = append([]string{}, t.order[t.head:]...)
		t.head = 0
	}
	return true
}
