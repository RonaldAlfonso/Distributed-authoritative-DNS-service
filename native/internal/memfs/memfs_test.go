package memfs

import (
	"bytes"
	"testing"
)

func TestACrashKeepsWhatWasFlushedAndUndoesTheRest(t *testing.T) {
	f := New()
	f.Append("log/a", []byte("hello"))
	f.Flush("log/a")
	f.Append("log/a", []byte(" world"))
	f.Append("log/never", []byte("x"))
	f.Replace("hardstate", []byte("t1"))
	f.Crash(func(path string, pending int) int {
		if path == "log/a" {
			return 3
		}
		return 0
	})
	if data, _, _ := f.Read("log/a"); string(data) != "hello wo" {
		t.Fatalf("torn write kept %q", data)
	}
	if _, ok, _ := f.Read("log/never"); ok {
		t.Fatal("a file never flushed survived")
	}
	if data, _, _ := f.Read("hardstate"); string(data) != "t1" {
		t.Fatal("a replace was lost")
	}
}

func TestATruncateThatWasNotFlushedIsUndone(t *testing.T) {
	f := New()
	f.Append("seg", []byte("0123456789"))
	f.Flush("seg")
	f.Truncate("seg", 4) // shorter than what is durable: nothing is pending
	f.Crash(func(string, int) int { return 5 })
	if data, _, _ := f.Read("seg"); !bytes.Equal(data, []byte("0123456789")) {
		t.Fatalf("got %q", data)
	}
}
