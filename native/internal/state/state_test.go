package state

// What the cases from Python cannot reach: indexes past 2^32, the sharing of the zones between versions, and the order in which the
// deduplication table forgets.

import (
	"testing"

	"p18/internal/dns"
	"p18/internal/ops"
)

func mustName(t *testing.T, text string) dns.Name {
	t.Helper()
	n, err := dns.ParseName(text)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func createCommand(t *testing.T, id, apex string) Command {
	t.Helper()
	z := mustName(t, apex)
	soa := dns.SOA{Mname: mustName(t, "ns1."+apex), Rname: mustName(t, "admin."+apex), Serial: 99, Refresh: 3600, Retry: 600, Expire: 86400,
		Minimum: 60}
	op, err := ops.MakeCreateZone(z, soa, 300, []dns.Name{mustName(t, "ns1."+apex)}, 300)
	if err != nil {
		t.Fatal(err)
	}
	c, err := MakeOperationCommand(id, "admin", 1, op)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func putCommand(t *testing.T, id, apex, owner string, octet byte) Command {
	t.Helper()
	put, err := ops.MakePut(mustName(t, owner), dns.TypeA, 60, []dns.Rdata{dns.A{Address: []byte{10, 0, 0, octet}}})
	if err != nil {
		t.Fatal(err)
	}
	op, err := ops.MakePutRRset(mustName(t, apex), put, nil)
	if err != nil {
		t.Fatal(err)
	}
	c, err := MakeOperationCommand(id, "admin", 1, op)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func apply(t *testing.T, s *State, index uint64, c Command) *Outcome {
	t.Helper()
	o, err := s.Apply(index, c)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestTheSerialIsTheIndexModulo2To32(t *testing.T) {
	s := New(Cap, MaxZones)
	s.LastApplied = 1<<32 + 4
	o := apply(t, s, 1<<32+5, createCommand(t, "c1", "example.test."))
	z := s.Zone(mustName(t, "example.test."))
	if !o.Accepted || z.Version != 1<<32+5 || z.SOA().Rdata[0].(dns.SOA).Serial != 5 {
		t.Fatalf("%+v version %d serial %d", o, z.Version, z.SOA().Rdata[0].(dns.SOA).Serial)
	}
	back, err := FromSnapshot(s.SnapshotBody(), Cap, MaxZones)
	if err != nil || back.Zone(mustName(t, "example.test.")).Version != 1<<32+5 {
		t.Fatal("a version past 2^32 does not read back:", err)
	}
}

func TestEntriesAreAppliedInOrderOnly(t *testing.T) {
	s := New(Cap, MaxZones)
	if _, err := s.Apply(2, Noop); err == nil {
		t.Fatal("entry 2 was applied before entry 1")
	}
	if o := apply(t, s, 1, Noop); o != nil || s.LastApplied != 1 {
		t.Fatal("a no-op has no outcome and still counts")
	}
}

func TestAMapOfZonesHandedOutNeverChanges(t *testing.T) {
	s := New(Cap, MaxZones)
	apply(t, s, 1, createCommand(t, "c1", "example.test."))
	before, generation := s.Zones(), s.Generation
	old := before[mustName(t, "example.test.").Key()]
	apply(t, s, 2, putCommand(t, "p1", "example.test.", "www.example.test.", 1))
	if before[mustName(t, "example.test.").Key()] != old || old.RRset(mustName(t, "www.example.test."), dns.TypeA) != nil {
		t.Fatal("a reader of the old zones saw the change")
	}
	if s.Generation == generation {
		t.Fatal("the zones changed and the generation did not")
	}
	generation = s.Generation
	if o := apply(t, s, 3, putCommand(t, "p2", "example.test.", "www.example.test.", 1)); o.Code != "no_change" || s.Generation != generation {
		t.Fatalf("a change that changes nothing: %+v", o)
	}
}

func TestTheTableForgetsTheOldestFirst(t *testing.T) {
	s := New(3, MaxZones)
	apply(t, s, 1, createCommand(t, "c1", "example.test."))
	for i := 2; i <= 5; i++ {
		apply(t, s, uint64(i), putCommand(t, "p"+string(rune('0'+i)), "example.test.", "www.example.test.", byte(i)))
	}
	var ids []string
	for _, item := range s.DedupItems() {
		ids = append(ids, item.ID)
	}
	if len(ids) != 3 || ids[0] != "p3" || ids[2] != "p5" {
		t.Fatal(ids)
	}
	if _, ok := s.Lookup("c1"); ok {
		t.Fatal("the oldest ID is still remembered")
	}
	// a retry of a forgotten ID is applied again: the cap must cover the time a copy can arrive
	if o := apply(t, s, 6, putCommand(t, "p2", "example.test.", "www.example.test.", 2)); o.Duplicate || o.Code != "applied" {
		t.Fatalf("%+v", o)
	}
	if o := apply(t, s, 7, putCommand(t, "p5", "example.test.", "www.example.test.", 5)); !o.Duplicate || o.Index != 5 {
		t.Fatalf("a remembered retry gives the first outcome: %+v", o)
	}
}

func TestManyIDsKeepTheirOrderAcrossTheQueueCompaction(t *testing.T) {
	table := NewTable(10)
	for i := 0; i < 5000; i++ {
		table.Add(string(rune('a'+i%26))+string(rune('0'+i/26%10))+string(rune('A'+i/260)), Record{Index: uint64(i + 1)})
	}
	items := table.Items()
	if len(items) != 10 {
		t.Fatal(len(items))
	}
	for i, item := range items {
		if item.Record.Index != uint64(4991+i) {
			t.Fatalf("item %d has index %d", i, item.Record.Index)
		}
	}
}
