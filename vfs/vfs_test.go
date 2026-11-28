package vfs

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"testing"
)

// fileContract runs the same table of checks against every FS.
func TestFileSystems(t *testing.T) {
	dir := t.TempDir()
	systems := []struct {
		name string
		fs   FS
		path func(string) string
	}{
		{"os", OS{}, func(n string) string { return filepath.Join(dir, n) }},
		{"mem", NewMem(), func(n string) string { return n }},
		{"powerloss", NewPowerLoss(1), func(n string) string { return n }},
	}
	for _, sys := range systems {
		t.Run(sys.name, func(t *testing.T) {
			fs, p := sys.fs, sys.path
			if fs.Exists(p("a")) {
				t.Fatal("file exists before creation")
			}
			f, err := fs.OpenFile(p("a"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("hello"), 3); err != nil {
				t.Fatal(err)
			}
			if sz, _ := f.Size(); sz != 8 {
				t.Fatalf("size %d", sz)
			}
			buf := make([]byte, 8)
			if _, err := f.ReadAt(buf, 0); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(buf, []byte("\x00\x00\x00hello")) {
				t.Fatalf("read %q", buf)
			}
			if n, err := f.ReadAt(make([]byte, 4), 6); n != 2 || !errors.Is(err, io.EOF) {
				t.Fatalf("short read: %d %v", n, err)
			}
			if n, err := f.ReadAt(nil, 100); n != 0 || err != nil {
				t.Fatalf("empty read: %d %v", n, err)
			}
			if err := f.Truncate(4); err != nil {
				t.Fatal(err)
			}
			if sz, _ := f.Size(); sz != 4 {
				t.Fatalf("size after truncate %d", sz)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := fs.SyncDir(p("a")); err != nil {
				t.Fatal(err)
			}
			if err := fs.Rename(p("a"), p("b")); err != nil {
				t.Fatal(err)
			}
			if fs.Exists(p("a")) || !fs.Exists(p("b")) {
				t.Fatal("rename did not move the file")
			}
			if err := fs.Remove(p("b")); err != nil {
				t.Fatal(err)
			}
			if fs.Exists(p("b")) {
				t.Fatal("remove failed")
			}
			if err := fs.Remove(p("missing")); err == nil {
				t.Fatal("removing a missing file should fail")
			}
			_ = f.Close()
		})
	}
}

func TestPowerLossSemantics(t *testing.T) {
	tests := []struct {
		name  string
		mode  CrashMode
		setup func(fs *PowerLoss, f File)
		want  string
		exist bool
	}{
		{"unsynced write lost", CrashSyncedOnly, func(fs *PowerLoss, f File) {
			_, _ = f.WriteAt([]byte("x"), 0)
			_ = fs.SyncDir("f")
		}, "", true},
		{"synced write kept", CrashSyncedOnly, func(fs *PowerLoss, f File) {
			_, _ = f.WriteAt([]byte("x"), 0)
			_ = f.Sync()
			_ = fs.SyncDir("f")
		}, "x", true},
		{"creation without SyncDir lost", CrashSyncedOnly, func(fs *PowerLoss, f File) {
			_, _ = f.WriteAt([]byte("x"), 0)
			_ = f.Sync()
		}, "", false},
		{"all writes before freeze kept", CrashAllWrites, func(fs *PowerLoss, f File) {
			_ = fs.SyncDir("f")
			_, _ = f.WriteAt([]byte("ab"), 0)
			fs.Freeze(0)
			_, _ = f.WriteAt([]byte("c"), 2) // after the power cut
			_ = f.Sync()                     // "succeeds" but is not durable
		}, "ab", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := NewPowerLoss(1)
			f, _ := fs.OpenFile("f")
			tc.setup(fs, f)
			fs.Crash(tc.mode)
			if fs.Exists("f") != tc.exist {
				t.Fatalf("exists = %v", !tc.exist)
			}
			if !tc.exist {
				return
			}
			g, _ := fs.OpenFile("f")
			sz, _ := g.Size()
			buf := make([]byte, sz)
			_, _ = g.ReadAt(buf, 0)
			if string(buf) != tc.want {
				t.Fatalf("contents %q, want %q", buf, tc.want)
			}
		})
	}
	fs := NewPowerLoss(1)
	fs.FailSync(func(string) error { return errors.New("EIO") })
	f, _ := fs.OpenFile("f")
	if err := f.Sync(); err == nil {
		t.Fatal("injected sync failure not returned")
	}
}
