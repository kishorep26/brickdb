// Package vfs is a tiny file-system abstraction so the engine can run against
// the real OS file system or an in-memory one (used by tests and the
// WebAssembly build, which has no file system).
package vfs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// File is the subset of *os.File the engine needs.
type File interface {
	io.ReaderAt
	io.WriterAt
	Sync() error
	Size() (int64, error)
	Truncate(size int64) error
	Close() error
}

// FS opens, renames and removes files.
type FS interface {
	// OpenFile opens name for reading and writing, creating it if needed.
	OpenFile(name string) (File, error)
	// Exists reports whether name exists.
	Exists(name string) bool
	// Rename atomically replaces newName with oldName and makes the rename
	// durable.
	Rename(oldName, newName string) error
	// Remove deletes a file.
	Remove(name string) error
	// SyncDir makes the creation, rename or removal of name durable by
	// syncing its directory.
	SyncDir(name string) error
}

// OS is the operating-system file system.
type OS struct{}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// OpenFile implements FS.
func (OS) OpenFile(name string) (File, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

// Exists implements FS.
func (OS) Exists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

// Rename implements FS. The containing directory is fsynced so the rename
// itself is durable.
func (OS) Rename(oldName, newName string) error {
	if err := os.Rename(oldName, newName); err != nil {
		return err
	}
	return OS{}.SyncDir(newName)
}

// SyncDir implements FS.
func (OS) SyncDir(name string) error {
	d, err := os.Open(filepath.Dir(name))
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// Remove implements FS.
func (OS) Remove(name string) error { return os.Remove(name) }

// Mem is an in-memory FS. It is safe for concurrent use.
type Mem struct {
	mu    sync.Mutex
	files map[string]*memData
}

type memData struct {
	mu   sync.RWMutex
	data []byte
}

// NewMem returns an empty in-memory file system.
func NewMem() *Mem { return &Mem{files: map[string]*memData{}} }

type memFile struct {
	d      *memData
	closed bool
}

// OpenFile implements FS.
func (m *Mem) OpenFile(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.files[name]
	if !ok {
		d = &memData{}
		m.files[name] = d
	}
	return &memFile{d: d}, nil
}

// Exists implements FS.
func (m *Mem) Exists(name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.files[name]
	return ok
}

// Rename implements FS.
func (m *Mem) Rename(oldName, newName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.files[oldName]
	if !ok {
		return os.ErrNotExist
	}
	delete(m.files, oldName)
	m.files[newName] = d
	return nil
}

// SyncDir implements FS (a no-op: Mem has no durability model; see PowerLoss).
func (m *Mem) SyncDir(string) error { return nil }

// Remove implements FS.
func (m *Mem) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.files[name]; !ok {
		return os.ErrNotExist
	}
	delete(m.files, name)
	return nil
}

var errClosed = errors.New("vfs: file closed")

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, errClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	f.d.mu.RLock()
	defer f.d.mu.RUnlock()
	if off >= int64(len(f.d.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.d.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, errClosed
	}
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	end := off + int64(len(p))
	if n := int64(len(f.d.data)); end > n {
		if end > int64(cap(f.d.data)) {
			// grow geometrically so appending pages is amortized O(1)
			nd := make([]byte, end, max(end, 2*int64(cap(f.d.data))))
			copy(nd, f.d.data)
			f.d.data = nd
		} else {
			f.d.data = f.d.data[:end]
			clear(f.d.data[n:end]) // bytes past a truncation must read as zeros
		}
	}
	copy(f.d.data[off:], p)
	return len(p), nil
}

func (f *memFile) Sync() error { return nil }

func (f *memFile) Size() (int64, error) {
	f.d.mu.RLock()
	defer f.d.mu.RUnlock()
	return int64(len(f.d.data)), nil
}

func (f *memFile) Truncate(size int64) error {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	if size < int64(len(f.d.data)) {
		f.d.data = f.d.data[:size]
	} else {
		nd := make([]byte, size)
		copy(nd, f.d.data)
		f.d.data = nd
	}
	return nil
}

func (f *memFile) Close() error { f.closed = true; return nil }
