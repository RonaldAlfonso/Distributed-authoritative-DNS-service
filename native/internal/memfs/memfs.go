// Package memfs is a FileStore in memory that knows what a crash would keep (ports.FileStore). Port of
// src/p18/adapters/storage_mem.py.
//
// Each file has its current content and its durable content: the bytes that are on the disk for sure. Crash keeps only the durable
// content, as a power cut or a kernel crash would. A process kill loses nothing that reached the store, so it needs no call here.
//
// It is used by the tests of the store and of the node, and by simulations: a missing Flush in the code under test shows up as lost
// data after Crash. It is one value for one goroutine, like the store that uses it.
package memfs

import (
	"bytes"
	"fmt"
	"sort"
	"strings"

	"p18/internal/ports"
)

// Keep says how many of the pending bytes, appended to path after its last flush, reach the disk anyway in a crash (a torn write).
type Keep func(path string, pending int) int

type Files struct {
	files   map[string][]byte // current content
	durable map[string][]byte // content a crash keeps; no key: the file is lost
}

func New() *Files { return &Files{files: map[string][]byte{}, durable: map[string][]byte{}} }

func check(path string) error {
	if !ports.IsValidPath(path) {
		return fmt.Errorf("invalid path %q", path)
	}
	return nil
}

func clone(b []byte) []byte { return append([]byte{}, b...) }

func (f *Files) Read(path string) ([]byte, bool, error) {
	if err := check(path); err != nil {
		return nil, false, err
	}
	data, ok := f.files[path]
	return clone(data), ok, nil
}

// ReadTail is the last size bytes of the file and the offset where they start (0 when they are the whole file); ok is false if missing.
func (f *Files) ReadTail(path string, size int64) (int64, []byte, bool, error) {
	if err := check(path); err != nil {
		return 0, nil, false, err
	}
	content, ok := f.files[path]
	if !ok {
		return 0, nil, false, nil
	}
	offset := max(0, int64(len(content))-max(0, size))
	return offset, clone(content[offset:]), true, nil
}

func (f *Files) Append(path string, data []byte) error {
	if err := check(path); err != nil {
		return err
	}
	f.files[path] = append(clone(f.files[path]), data...)
	return nil
}

func (f *Files) Flush(path string) error {
	if err := check(path); err != nil {
		return err
	}
	if data, ok := f.files[path]; ok {
		f.durable[path] = clone(data)
	}
	return nil
}

func (f *Files) Replace(path string, data []byte) error {
	if err := check(path); err != nil {
		return err
	}
	f.files[path], f.durable[path] = clone(data), clone(data)
	return nil
}

func (f *Files) List(prefix string) ([]string, error) {
	var out []string
	for path := range f.files {
		if strings.HasPrefix(path, prefix) {
			out = append(out, path)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (f *Files) Remove(path string) error {
	if err := check(path); err != nil {
		return err
	}
	delete(f.files, path)
	delete(f.durable, path)
	return nil
}

func (f *Files) Truncate(path string, size int64) error {
	if err := check(path); err != nil {
		return err
	}
	data, ok := f.files[path]
	if !ok || size < 0 || size > int64(len(data)) {
		return fmt.Errorf("cannot truncate %q to %d bytes", path, size)
	}
	f.files[path] = clone(data[:size])
	return nil
}

// Crash loses every change that was not flushed. Only bytes appended after the last flush can survive in part, and only if keep says so.
// A truncate that was not flushed is undone. A file never flushed is gone unless some of its bytes are kept.
func (f *Files) Crash(keep Keep) {
	files := map[string][]byte{}
	for path, content := range f.files {
		durable, isDurable := f.durable[path]
		kept := 0
		if keep != nil && bytes.HasPrefix(content, durable) {
			pending := len(content) - len(durable)
			kept = max(0, min(pending, keep(path, pending)))
		}
		if isDurable || kept > 0 {
			survives := clone(durable)
			if kept > 0 { // a truncate not flushed can leave content shorter than what is durable: nothing pending then
				survives = append(survives, content[len(durable):len(durable)+kept]...)
			}
			files[path] = survives
		}
	}
	f.files = files
	f.durable = map[string][]byte{}
	for path, data := range files {
		f.durable[path] = clone(data)
	}
}

// Set puts content under path as if it had always been on the disk: for tests that damage files. nil removes the file.
func (f *Files) Set(path string, data []byte) {
	if data == nil {
		delete(f.files, path)
		delete(f.durable, path)
		return
	}
	f.files[path], f.durable[path] = clone(data), clone(data)
}
