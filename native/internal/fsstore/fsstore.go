package fsstore

// The FileStore port on the file system: the real disk of one node. Port of src/p18/adapters/storage_fs.py.
//
// It follows the write discipline of DS-03 6.3, so that what the port calls durable survives a power cut, not only a process kill:
//
//   - Append writes through a descriptor that this store keeps open for the file, and Flush syncs that same descriptor. On Linux a
//     write-back error that happens after the write is reported once, to a descriptor that was open at the time; a descriptor opened for
//     the fsync afterwards sees nothing and reports success for data that never reached the disk. So the descriptor that wrote is the one
//     that syncs. At most MaxOpen descriptors are kept: the one used longest ago is synced and closed to make room, so an error on it
//     still stops the node, and Close releases them all.
//   - The first flush of a file in this process also syncs its directory and every directory up to the root: a new file, or a new
//     directory, is not durable until the directory that names it is synced.
//   - Replace writes <path>.tmp, syncs it, renames it over the path and syncs the directories. A crash leaves the old content or the new
//     one, and at worst a .tmp file, which List shows so that recovery can delete it.
//   - Remove syncs the directory after unlinking, so a removed file cannot come back.
//
// A missing file reads as missing. Any other failure is returned and stops the node (P7): after a failed fsync the content of the disk is
// unknown, so it is never retried. Needs a POSIX system, where a directory can be opened and synced.
//
// The store may be used from several goroutines (the loop writes the log while the HTTP handlers write the audit file). One lock guards the
// table of descriptors and each descriptor has a lock of its own, so a slow fsync of one file never holds up the writes of another.

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"

	"p18/internal/ports"
)

// MaxOpen is how many descriptors are kept open for appending: the log segment, the audit file and a few more.
const MaxOpen = 8

// What the store does to make data durable; the tests put recorders here.
var (
	syncFile = func(f *os.File) error { return f.Sync() }
	syncDir  = func(dir string) error {
		d, err := os.Open(dir)
		if err != nil {
			return err
		}
		defer d.Close()
		return d.Sync()
	}
)

// noFile says whether an error means that the path names no file: the port treats all of them as a missing file.
func noFile(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EISDIR) || errors.Is(err, syscall.ENOTDIR)
}

type handle struct {
	mu   sync.Mutex
	file *os.File // nil once it is closed
	used uint64   // when it was last looked up: the smallest is the one used longest ago
}

// retire closes the descriptor, after syncing it if sync. A failed sync is returned, and the descriptor is closed all the same.
func (h *handle) retire(sync bool) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.file == nil {
		return nil
	}
	var err error
	if sync {
		err = syncFile(h.file)
	}
	if cerr := h.file.Close(); err == nil {
		err = cerr
	}
	h.file = nil
	return err
}

type Store struct {
	root    string
	mu      sync.Mutex // guards the fields below, never held across a write or a sync
	named   map[string]bool
	handles map[string]*handle
	clock   uint64
}

var _ ports.FileStore = (*Store)(nil)

// Open uses root as the data directory, creating it if needed.
func Open(root string) (*Store, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(abs); err != nil || !info.IsDir() {
		if err := os.MkdirAll(abs, 0o755); err != nil {
			return nil, err
		}
		if err := syncDir(filepath.Dir(abs)); err != nil {
			return nil, err
		}
	}
	return &Store{root: abs, named: map[string]bool{}, handles: map[string]*handle{}}, nil
}

func (s *Store) full(path string) (string, error) {
	if !ports.IsValidPath(path) {
		return "", fmt.Errorf("invalid path %q", path)
	}
	return filepath.Join(s.root, filepath.FromSlash(path)), nil
}

func (s *Store) Read(path string) ([]byte, bool, error) {
	full, err := s.full(path)
	if err != nil {
		return nil, false, err
	}
	data, err := os.ReadFile(full)
	if err != nil {
		if noFile(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return data, true, nil
}

// ReadTail is the last size bytes of the file and the offset where they start (0 when they are the whole file); ok is false if the file
// does not exist. For a file that is only ever appended to and whose end is what matters, such as the audit file.
func (s *Store) ReadTail(path string, size int64) (offset int64, data []byte, ok bool, err error) {
	full, err := s.full(path)
	if err != nil {
		return 0, nil, false, err
	}
	f, err := os.Open(full)
	if err != nil {
		if noFile(err) {
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	defer f.Close()
	end, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		if noFile(err) {
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	offset = max(0, end-max(0, size))
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return 0, nil, false, err
	}
	data, err = io.ReadAll(f)
	if err != nil {
		if noFile(err) {
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	return offset, data, true, nil
}

func (s *Store) Append(path string, data []byte) error {
	full, err := s.full(path)
	if err != nil {
		return err
	}
	for {
		h, err := s.handle(path, full, true)
		if err != nil {
			return err
		}
		h.mu.Lock()
		if h.file != nil {
			_, err := h.file.Write(data) // Write goes on until every byte is written, or fails
			h.mu.Unlock()
			return err
		}
		h.mu.Unlock()
		// The descriptor was closed (evicted, or the file was replaced or removed) between the lookup and the lock: look again.
	}
}

func (s *Store) Flush(path string) error {
	full, err := s.full(path)
	if err != nil {
		return err
	}
	for {
		h, err := s.handle(path, full, false)
		if err != nil {
			return err
		}
		if h == nil {
			return nil
		}
		h.mu.Lock()
		if h.file != nil {
			err := syncFile(h.file) // the descriptor that wrote: an error of an earlier write is reported to it and to no other
			h.mu.Unlock()
			if err != nil {
				return err
			}
			break
		}
		h.mu.Unlock()
	}
	s.mu.Lock()
	named := s.named[path]
	s.mu.Unlock()
	if !named {
		if err := s.syncParents(path); err != nil {
			return err
		}
		s.mu.Lock()
		s.named[path] = true
		s.mu.Unlock()
	}
	return nil
}

func (s *Store) Replace(path string, data []byte) error {
	full, err := s.full(path)
	if err != nil {
		return err
	}
	if err := s.drop(path); err != nil { // the descriptor would go on pointing at the file that is about to be replaced
		return err
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	tmp := full + ports.TmpSuffix
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := syncFile(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, full); err != nil {
		return err
	}
	if err := s.syncParents(path); err != nil {
		return err
	}
	s.mu.Lock()
	s.named[path] = true
	s.mu.Unlock()
	return nil
}

func (s *Store) List(prefix string) ([]string, error) {
	// Only the folder the prefix names is walked ("snap/" walks snap, "log/1" walks log): the node asks for its snapshots on its loop,
	// and walking the whole data folder (the log, the audit file, the events) cost every such call the size of the folder.
	start := s.root
	if slash := strings.LastIndexByte(prefix, '/'); slash > 0 {
		folder, err := s.full(prefix[:slash])
		if err != nil {
			return nil, err
		}
		if _, err := os.Stat(folder); err != nil {
			if noFile(err) {
				return nil, nil
			}
			return nil, err
		}
		start = folder
	}
	var found []string
	err := filepath.WalkDir(start, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(s.root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, prefix) {
			found = append(found, rel)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(found)
	return found, nil
}

func (s *Store) Remove(path string) error {
	full, err := s.full(path)
	if err != nil {
		return err
	}
	if err := s.drop(path); err != nil { // a descriptor on an unlinked file would take writes that nobody can read
		return err
	}
	if info, err := os.Lstat(full); err == nil && info.IsDir() {
		return nil // a directory is not a file: os.Remove would delete an empty one
	}
	if err := os.Remove(full); err != nil {
		if noFile(err) {
			return nil
		}
		return err
	}
	s.mu.Lock()
	delete(s.named, path)
	s.mu.Unlock()
	return syncDir(filepath.Dir(full))
}

func (s *Store) Truncate(path string, size int64) error {
	full, err := s.full(path)
	if err != nil {
		return err
	}
	info, err := os.Stat(full)
	if err != nil || !info.Mode().IsRegular() || size < 0 || size > info.Size() {
		return fmt.Errorf("cannot truncate %q to %d bytes", path, size)
	}
	// Cut through the descriptor that wrote the file when there is one: it stays valid (it appends at the new end) and it still carries the
	// error of a write-back that failed on the part of the file that is kept.
	for {
		h, err := s.handle(path, full, false)
		if err != nil {
			return err
		}
		if h == nil {
			return os.Truncate(full, size)
		}
		h.mu.Lock()
		if h.file != nil {
			err := h.file.Truncate(size)
			h.mu.Unlock()
			return err
		}
		h.mu.Unlock()
	}
}

// Close closes every descriptor the store keeps. The store is still usable: a descriptor is opened again when the file is next written.
func (s *Store) Close() error {
	s.mu.Lock()
	handles := s.handles
	s.handles = map[string]*handle{}
	s.mu.Unlock()
	var first error
	for _, h := range handles {
		if err := h.retire(false); err != nil && first == nil { // what was appended and not flushed was never promised to be durable
			first = err
		}
	}
	return first
}

// OpenDescriptors is how many descriptors the store keeps open now (at most MaxOpen).
func (s *Store) OpenDescriptors() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.handles)
}

// handle is the descriptor for appending to the file, opened if there is none; nil if the file does not exist and create is false. The
// descriptor that has gone unused longest is synced and closed when there are more than MaxOpen.
func (s *Store) handle(path, full string, create bool) (*handle, error) {
	var evicted []*handle
	s.mu.Lock()
	s.clock++
	if h := s.handles[path]; h != nil {
		h.used = s.clock
		s.mu.Unlock()
		return h, nil
	}
	flags := os.O_WRONLY | os.O_APPEND
	if create {
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		flags |= os.O_CREATE
	}
	f, err := os.OpenFile(full, flags, 0o644)
	if err != nil {
		s.mu.Unlock()
		if noFile(err) && !create {
			return nil, nil
		}
		return nil, err
	}
	h := &handle{file: f, used: s.clock}
	s.handles[path] = h
	for len(s.handles) > MaxOpen {
		oldest := ""
		for p, other := range s.handles {
			if oldest == "" || other.used < s.handles[oldest].used {
				oldest = p
			}
		}
		evicted = append(evicted, s.handles[oldest])
		delete(s.handles, oldest)
	}
	s.mu.Unlock()
	for _, old := range evicted {
		if err := old.retire(true); err != nil { // an error on it must still be heard: its writes may never have been synced
			return nil, err
		}
	}
	return h, nil
}

func (s *Store) drop(path string) error {
	s.mu.Lock()
	h := s.handles[path]
	delete(s.handles, path)
	s.mu.Unlock()
	if h != nil {
		return h.retire(false)
	}
	return nil
}

// syncParents syncs the directory of the file and each one above it, up to the root.
func (s *Store) syncParents(path string) error {
	parts := strings.Split(path, "/")
	parts = parts[:len(parts)-1]
	for depth := len(parts); depth >= 0; depth-- {
		if err := syncDir(filepath.Join(append([]string{s.root}, parts[:depth]...)...)); err != nil {
			return err
		}
	}
	return nil
}
