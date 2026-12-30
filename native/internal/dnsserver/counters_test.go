package dnsserver

import (
	"reflect"
	"sync"
	"testing"
)

func countingServer() *Server {
	return &Server{counts: map[string]int64{}, perAddress: map[string]int{}}
}

// BenchmarkTheCountsOfOneQuery is what every UDP query counts: received, sent and its answer, from every worker at once.
func BenchmarkTheCountsOfOneQuery(b *testing.B) {
	s := countingServer()
	reply := []byte{0, 1, 0x84, 0x00} // QR AA, NOERROR
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s.count("udp_received")
			s.countReply(reply)
			s.count("udp_sent")
		}
	})
}

func TestTheCountsAreTheSameFromManyGoroutinesAndOnlyWhatWasCountedIsShown(t *testing.T) {
	s := countingServer()
	if got := s.Stats(); !reflect.DeepEqual(got, map[string]any{"rcodes": map[string]any{}}) {
		t.Fatal(got)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				s.count("udp_received")
				s.countReply([]byte{0, 1, 0x84, 0x00}) // NOERROR with AA
				s.countReply([]byte{0, 1, 0x80, 0x05}) // REFUSED
				s.count("udp_sent")
				s.count("tcp_errors") // a key that is not on the path of every query
			}
		}()
	}
	wg.Wait()
	want := map[string]any{"udp_received": int64(8000), "udp_sent": int64(8000), "aa_answers": int64(8000), "tcp_errors": int64(8000),
		"rcodes": map[string]any{"0": int64(8000), "5": int64(8000)}}
	if got := s.Stats(); !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
}
